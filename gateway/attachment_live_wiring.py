"""Live wiring for the trusted attachment-ingress path (M5T-5b, gateway side).

Provides the real components the gateway registers when M5T is activated, and a single factory both
the gateway and the production-path stub test use (no test-only special wiring):

  * TelegramDownloadPort  - streams the exact bytes for a file_id via python-telegram-bot. No
                            download URL / bot token is ever logged; size + timeout enforced.
  * CliPayloadIngress     - PayloadRegistrar that shells out (shell=false) to the executor CLI
                            ``hermes-executor-payload-ingress``: payload bytes via STDIN, trusted
                            metadata as JSON via a dedicated FD, so IDs never reach argv/ps/env. It
                            registers under the sentinel project and writes the retention record
                            entirely server-side; the gateway never imports the M5R payload package
                            nor touches the executor state dir.
  * LiveAttachmentIngestHandler - authorize -> download -> CLI-register -> opaque_payload result.
  * create_live_attachment_handler(...) - the shared factory.
  * register_attachment_ingress(hooks, handler) - idempotent registration (exactly one consumer).

Carries no payload bytes / tokens / URLs / store paths into logs, argv, env, or results.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import subprocess
from typing import Any, Callable, Dict, Optional

from gateway.attachment_ingress import ATTACHMENT_INGRESS_EVENT, sanitize_filename
from gateway.attachment_trusted_ingest import AttachmentIngestResult, IngestLimits, InMemoryDedup

logger = logging.getLogger(__name__)

DEFAULT_CLI = os.path.expanduser("~/.local/bin/hermes-executor-payload-ingress")
DEFAULT_PAYLOAD_LIB = os.path.expanduser("~/.local/lib/hermes-executor-entry")
DEFAULT_STATE = os.path.expanduser("~/.local/state/hermes-executor")

_RC_CODE = {
    20: "INVALID_ARGUMENTS", 21: "UNAUTHORIZED_CONTEXT", 22: "PAYLOAD_TOO_LARGE",
    23: "PAYLOAD_READ_FAILED", 24: "PAYLOAD_REGISTER_FAILED", 25: "RETENTION_WRITE_FAILED",
    26: "DUPLICATE_CONFLICT", 27: "INTERNAL_ERROR",
}


class DownloadError(Exception):
    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


class IngressCliError(Exception):
    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


# ---------------------------------------------------------------- TelegramDownloadPort
class TelegramDownloadPort:
    """Streams the exact bytes for a Telegram file_id. python-telegram-bot only offers a full
    download (get_file -> download_as_bytearray); we enforce the size limit before and after and
    never log the file_path/URL or the bot token."""

    def __init__(self, bot_provider: Callable[[], Any], *, max_bytes: int = 64 * 1024,
                 timeout_s: float = 30.0):
        self._bot_provider = bot_provider
        self._max_bytes = max_bytes
        self._timeout_s = timeout_s

    async def stream(self, file_id: str, *, declared_size: Optional[int]):
        bot = self._bot_provider()
        if bot is None:
            raise DownloadError("NO_BOT")
        if isinstance(declared_size, int) and declared_size > self._max_bytes:
            raise DownloadError("TOO_LARGE")
        tg_file = await asyncio.wait_for(bot.get_file(file_id), timeout=self._timeout_s)
        data = await asyncio.wait_for(tg_file.download_as_bytearray(), timeout=self._timeout_s)
        if len(data) > self._max_bytes:
            raise DownloadError("TOO_LARGE")
        data = bytes(data)
        for i in range(0, len(data), 65536):
            yield data[i:i + 65536]


# ---------------------------------------------------------------- CLI registrar
class CliPayloadIngress:
    """PayloadRegistrar backed by the executor CLI. Never imports the M5R payload package; never
    touches the executor state dir directly; never puts payload/IDs in argv/env."""

    def __init__(self, *, cli_path: str, payload_lib: str, python_exe: Optional[str] = None,
                 state_dir: str, max_bytes: int = 64 * 1024, timeout_s: float = 30.0):
        self._cli = cli_path
        self._lib = payload_lib
        self._py = python_exe or "/opt/homebrew/bin/python3"
        self._state = state_dir
        self._max_bytes = max_bytes
        self._timeout_s = timeout_s

    async def register(self, data: bytes, *, meta: Dict[str, Any]) -> Dict[str, Any]:
        return await asyncio.to_thread(self._run, data, dict(meta))

    def _run(self, data: bytes, meta: Dict[str, Any]) -> Dict[str, Any]:
        meta_bytes = json.dumps(meta, ensure_ascii=False).encode("utf-8")
        env = {"HX_PAYLOAD_LIB": self._lib, "HX_PYTHON": self._py,
               "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
               "HOME": os.environ.get("HOME", "/"), "LANG": "en_US.UTF-8"}
        r, w = os.pipe()
        argv = [self._cli, "--meta-fd", str(r), "--state-dir", self._state,
                "--max-bytes", str(self._max_bytes)]
        proc = None
        try:
            try:
                proc = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                        stderr=subprocess.PIPE, env=env, pass_fds=(r,),
                                        close_fds=True)
            except OSError:
                raise IngressCliError("CLI_MISSING")
            os.close(r); r = -1
            os.write(w, meta_bytes)
            os.close(w); w = -1
            out, err = proc.communicate(input=data, timeout=self._timeout_s)
        except subprocess.TimeoutExpired:
            if proc:
                proc.kill()
                proc.communicate()
            raise IngressCliError("CLI_TIMEOUT")
        finally:
            for _fd in (r, w):
                if _fd is not None and _fd >= 0:
                    try:
                        os.close(_fd)
                    except OSError:
                        pass
        rc = proc.returncode
        if rc != 0:
            raise IngressCliError(_RC_CODE.get(rc, "CLI_FAILED"))
        try:
            parsed = json.loads(out.decode("utf-8"))
        except Exception:
            raise IngressCliError("CLI_BAD_OUTPUT")
        if parsed.get("status") != "registered" or not parsed.get("payload_ref"):
            raise IngressCliError("CLI_BAD_OUTPUT")
        return {"payload_ref": parsed["payload_ref"], "size_bytes": parsed.get("size_bytes")}


# ---------------------------------------------------------------- live handler
class LiveAttachmentIngestHandler:
    """Registered ``attachment:ingress`` handler for the live path. Same result contract as the
    isolated TrustedAttachmentIngestHandler, but sources the full trusted context from the ingress
    event and registers via the CLI (which also writes the retention record)."""

    def __init__(self, *, authorizer: Callable[[Dict[str, Any]], bool],
                 downloader: TelegramDownloadPort, cli: CliPayloadIngress,
                 limits: Optional[IngestLimits] = None, dedup=None, ttl_seconds: int = 900):
        self._authorizer = authorizer
        self._downloader = downloader
        self._cli = cli
        self._limits = limits or IngestLimits()
        self._dedup = dedup if dedup is not None else InMemoryDedup()
        self._ttl = ttl_seconds

    async def handle(self, event_type: str, context: Dict[str, Any]):
        if event_type != ATTACHMENT_INGRESS_EVENT:
            return None
        src = str(context.get("platform") or "telegram")
        if context.get("attachment_kind") != "document":
            return AttachmentIngestResult("rejected", source=src, error_code="UNSUPPORTED_KIND").to_dict()
        if not context.get("file_id") or not context.get("message_id"):
            return AttachmentIngestResult("rejected", source=src, error_code="MISSING_IDS").to_dict()
        if not context.get("user_id") or not context.get("chat_id") or not context.get("file_unique_id"):
            return AttachmentIngestResult("rejected", source=src, error_code="MISSING_IDS").to_dict()
        try:
            if not self._authorizer(context):
                return AttachmentIngestResult("rejected", source=src, error_code="UNAUTHORIZED").to_dict()
        except Exception:
            return AttachmentIngestResult("failed", source=src, error_code="AUTHZ_ERROR").to_dict()

        key = context.get("update_id") or f"{context.get('chat_id')}:{context.get('message_id')}:{context.get('file_unique_id')}"
        prev = self._dedup.lookup(str(key))
        if prev is not None:
            return dict(prev)

        try:
            data = await self._download(str(context["file_id"]), context.get("declared_size_bytes"))
        except DownloadError as e:
            return AttachmentIngestResult("failed", source=src, error_code="DOWNLOAD_" + e.code).to_dict()
        except asyncio.TimeoutError:
            return AttachmentIngestResult("failed", source=src, error_code="DOWNLOAD_TIMEOUT").to_dict()
        except Exception:
            logger.warning("[attachment:ingress] download failed (%s)", src)
            return AttachmentIngestResult("failed", source=src, error_code="DOWNLOAD_FAILED").to_dict()

        fname = sanitize_filename(context.get("original_filename"))
        meta = {
            "platform": src,
            "authenticated_user_id": str(context["user_id"]),
            "authenticated_chat_id": str(context["chat_id"]),
            "update_id": context.get("update_id"),
            "message_id": context.get("message_id"),
            "file_unique_id": context.get("file_unique_id"),
            "source_message_reference": context.get("file_unique_id"),
            "original_filename": fname,
            "media_type": context.get("media_type") or "text/plain",
            "declared_size_bytes": len(data),
            "ttl_seconds": self._ttl,
        }
        try:
            reg = await self._cli.register(data, meta=meta)
        except IngressCliError as e:
            return AttachmentIngestResult("failed", source=src, error_code="CLI_" + e.code).to_dict()
        except Exception:
            logger.warning("[attachment:ingress] cli register failed (%s)", src)
            return AttachmentIngestResult("failed", source=src, error_code="CLI_FAILED").to_dict()

        result = AttachmentIngestResult(
            decision="registered", attachment_type="opaque_payload", payload_ref=reg.get("payload_ref"),
            original_filename=fname, media_type=meta["media_type"], size_bytes=reg.get("size_bytes"),
            registration_status="registered", source=src).to_dict()
        self._dedup.remember(str(key), result)
        return result

    async def _download(self, file_id: str, declared) -> bytes:
        buf = bytearray()
        limit = self._limits.max_file_bytes

        async def _collect():
            async for chunk in self._downloader.stream(file_id, declared_size=declared):
                buf.extend(chunk)
                if len(buf) > limit:
                    raise DownloadError("TOO_LARGE")

        await asyncio.wait_for(_collect(), timeout=self._limits.download_timeout_s)
        return bytes(buf)


# ---------------------------------------------------------------- factory + registration
def create_live_attachment_handler(*, bot_provider: Callable[[], Any],
                                   allowed_user_ids, cli_path: str = DEFAULT_CLI,
                                   payload_lib: str = DEFAULT_PAYLOAD_LIB,
                                   python_exe: Optional[str] = None, state_dir: str = DEFAULT_STATE,
                                   max_bytes: int = 64 * 1024, timeout_s: float = 30.0,
                                   ttl_seconds: int = 900) -> LiveAttachmentIngestHandler:
    """Shared factory used by BOTH the gateway and the production-path stub. ``allowed_user_ids`` is
    the server-side Telegram allow-list (strings); the handler authorizes each attachment against it
    (the model never supplies identity)."""
    allow = {str(u) for u in (allowed_user_ids or ())}

    def _authz(ctx: Dict[str, Any]) -> bool:
        return str(ctx.get("user_id")) in allow

    downloader = TelegramDownloadPort(bot_provider, max_bytes=max_bytes, timeout_s=timeout_s)
    cli = CliPayloadIngress(cli_path=cli_path, payload_lib=payload_lib, python_exe=python_exe,
                            state_dir=state_dir, max_bytes=max_bytes, timeout_s=timeout_s)
    limits = IngestLimits(max_file_bytes=max_bytes, download_timeout_s=timeout_s)
    return LiveAttachmentIngestHandler(authorizer=_authz, downloader=downloader, cli=cli,
                                       limits=limits, ttl_seconds=ttl_seconds)


def register_attachment_ingress(hooks: Any, handler: LiveAttachmentIngestHandler) -> bool:
    """Register the handler for ``attachment:ingress`` — exactly once (idempotent across reloads)."""
    lst = hooks._handlers.setdefault(ATTACHMENT_INGRESS_EVENT, [])
    for fn in lst:
        if getattr(getattr(fn, "__self__", None), "__class__", None) is LiveAttachmentIngestHandler:
            return False
    lst.append(handler.handle)
    return True
