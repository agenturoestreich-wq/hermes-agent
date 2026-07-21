"""Trusted attachment ingest (generic handler for the ``attachment:ingress`` hook).

A registered handler that, for a detected inbound attachment, TRUSTEDLY captures the bytes
server-side: authorize -> stream download (injected port) -> enforce limits -> compute SHA-256
and true size -> register via an injected registrar port -> return a structured opaque_payload
reference.

Platform- and store-agnostic. The Hermes core knows only: attachment metadata, a download-stream
port, a registrar port, an authorizer port, and an opaque result. It does NOT know any concrete
payload-store layout, filenames, claim/execute mechanics, dispatcher, runner, capability, or SSH
transfer -- those live behind the injected ports.

Never surfaces payload plaintext, local store paths, download URLs, or tokens. media_type and
original_filename are UNTRUSTED; original_filename is sanitized to a basename.
"""
from __future__ import annotations

import asyncio
import hashlib
import logging
from dataclasses import dataclass, field
from typing import Any, AsyncIterator, Dict, Optional, Protocol, runtime_checkable

from gateway.attachment_ingress import ATTACHMENT_INGRESS_EVENT, sanitize_filename

logger = logging.getLogger(__name__)

SUPPORTED_KINDS = ("document",)
_MAX_FILENAME_LEN = 200


class IngestError(Exception):
    """Internal ingest failure with a machine-readable, leak-free code."""

    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


# ------------------------------------------------------------------ injected ports
@runtime_checkable
class DownloadPort(Protocol):
    """Streams the raw attachment bytes in chunks. BINARY only -- no decode/normalization."""
    def stream(self, file_ref: str, *, declared_size: Optional[int]) -> AsyncIterator[bytes]: ...


@runtime_checkable
class PayloadRegistrarPort(Protocol):
    """Registers exact bytes server-side and returns an opaque reference + server-computed
    sha256/size. The concrete implementation owns all store specifics (kept out of core)."""
    async def register(self, data: bytes, *, media_type: Optional[str],
                       original_filename: Optional[str], source: str,
                       source_message_reference: Optional[str]) -> Dict[str, Any]: ...


@runtime_checkable
class AuthorizerPort(Protocol):
    """Confirms the ingest is permitted for this (already channel-authenticated) context."""
    def is_authorized(self, context: Dict[str, Any]) -> bool: ...


@runtime_checkable
class DedupPort(Protocol):
    def lookup(self, key: str) -> Optional[Dict[str, Any]]: ...
    def remember(self, key: str, result: Dict[str, Any]) -> None: ...


class InMemoryDedup:
    """Default process-local dedup (update_id / message identity -> prior result)."""

    def __init__(self) -> None:
        self._seen: Dict[str, Dict[str, Any]] = {}

    def lookup(self, key: str) -> Optional[Dict[str, Any]]:
        return self._seen.get(key)

    def remember(self, key: str, result: Dict[str, Any]) -> None:
        self._seen[key] = result


# ------------------------------------------------------------------ config + result
@dataclass
class IngestLimits:
    max_file_bytes: int = 64 * 1024
    download_timeout_s: float = 30.0
    max_chunk_bytes: int = 64 * 1024
    max_attachments_per_message: int = 8


@dataclass
class AttachmentIngestResult:
    decision: str                                   # pass | registered | rejected | failed
    attachment_type: Optional[str] = None           # "opaque_payload" when registered
    payload_ref: Optional[str] = None
    original_filename: Optional[str] = None
    media_type: Optional[str] = None
    size_bytes: Optional[int] = None
    registration_status: Optional[str] = None        # "registered"
    source: Optional[str] = None
    error_code: Optional[str] = None                 # leak-free code; never bytes/paths/tokens

    def to_dict(self) -> Dict[str, Any]:
        return {
            "decision": self.decision,
            "attachment_type": self.attachment_type,
            "payload_ref": self.payload_ref,
            "original_filename": self.original_filename,
            "media_type": self.media_type,
            "size_bytes": self.size_bytes,
            "registration_status": self.registration_status,
            "source": self.source,
            "error_code": self.error_code,
        }


def _dedup_key(ctx: Dict[str, Any]) -> Optional[str]:
    if ctx.get("update_id"):
        return f"u:{ctx['update_id']}"
    cid, mid, fuid = ctx.get("chat_id"), ctx.get("message_id"), ctx.get("file_unique_id")
    if cid and mid:
        return f"m:{cid}:{mid}:{fuid or ''}"
    return None


class TrustedAttachmentIngestHandler:
    """Registered ``attachment:ingress`` handler (stage: trusted download + registration).

    Returns a dict (AttachmentIngestResult) via the hook's ``emit_collect`` decision channel,
    or ``None`` (pass) for events it does not handle. Errors are fail-closed and leak-free; a
    failure yields a ``failed`` result and never a partial/registered payload.
    """

    def __init__(self, *, registrar: PayloadRegistrarPort, downloader: DownloadPort,
                 authorizer: AuthorizerPort, limits: Optional[IngestLimits] = None,
                 dedup: Optional[DedupPort] = None) -> None:
        self._registrar = registrar
        self._downloader = downloader
        self._authorizer = authorizer
        self._limits = limits or IngestLimits()
        self._dedup = dedup if dedup is not None else InMemoryDedup()

    async def handle(self, event_type: str, context: Dict[str, Any]):
        if event_type != ATTACHMENT_INGRESS_EVENT:
            return None
        src = str(context.get("platform") or "unknown")

        kind = context.get("attachment_kind")
        if kind not in SUPPORTED_KINDS:
            return AttachmentIngestResult("rejected", source=src, error_code="UNSUPPORTED_KIND").to_dict()
        if not context.get("message_id") or not context.get("file_id"):
            return AttachmentIngestResult("rejected", source=src, error_code="MISSING_IDS").to_dict()
        if not self._authorizer.is_authorized(context):
            return AttachmentIngestResult("rejected", source=src, error_code="UNAUTHORIZED").to_dict()

        key = _dedup_key(context)
        if key:
            prev = self._dedup.lookup(key)
            if prev is not None:
                return dict(prev)   # idempotent: same registered result, no second download

        try:
            data = await self._download(str(context["file_id"]), context.get("declared_size_bytes"))
        except asyncio.TimeoutError:
            return AttachmentIngestResult("failed", source=src, error_code="DOWNLOAD_TIMEOUT").to_dict()
        except IngestError as e:
            return AttachmentIngestResult("failed", source=src, error_code=e.code).to_dict()
        except Exception:   # never leak internals
            logger.warning("[attachment-ingest] download failed (%s)", src)
            return AttachmentIngestResult("failed", source=src, error_code="DOWNLOAD_FAILED").to_dict()

        declared = context.get("declared_size_bytes")
        if isinstance(declared, int) and declared >= 0 and len(data) != declared:
            return AttachmentIngestResult("failed", source=src, error_code="SIZE_MISMATCH").to_dict()

        fname = sanitize_filename(context.get("original_filename"))
        if fname and len(fname) > _MAX_FILENAME_LEN:
            fname = fname[-_MAX_FILENAME_LEN:]
        try:
            reg = await self._registrar.register(
                data, media_type=context.get("media_type"), original_filename=fname,
                source=src, source_message_reference=context.get("file_unique_id"))
        except Exception:
            logger.warning("[attachment-ingest] registrar failed (%s)", src)
            return AttachmentIngestResult("failed", source=src, error_code="REGISTRAR_FAILED").to_dict()

        result = AttachmentIngestResult(
            decision="registered", attachment_type="opaque_payload",
            payload_ref=reg.get("payload_ref"), original_filename=fname,
            media_type=reg.get("media_type"), size_bytes=reg.get("size_bytes"),
            registration_status="registered", source=src).to_dict()
        if key:
            self._dedup.remember(key, result)
        return result

    async def _download(self, file_ref: str, declared: Optional[int]) -> bytes:
        buf = bytearray()
        limit = self._limits.max_file_bytes

        async def _collect():
            async for chunk in self._downloader.stream(file_ref, declared_size=declared):
                if not isinstance(chunk, (bytes, bytearray)):
                    raise IngestError("STREAM_TYPE")
                buf.extend(chunk)
                if len(buf) > limit:
                    raise IngestError("TOO_LARGE")

        await asyncio.wait_for(_collect(), timeout=self._limits.download_timeout_s)
        return bytes(buf)
