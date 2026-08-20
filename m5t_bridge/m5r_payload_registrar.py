"""Concrete PayloadRegistrarPort backed by the M5R opaque-payload store.

Isolated from the generic Hermes core (no store specifics leak into gateway/*). The M5R store
is INJECTED as a ``register_fn`` (no hard import) so the fork stays decoupled and the unit under
test can wire the real store against a temporary state dir.

Provisional binding (M5T-2): a pure attachment upload does NOT yet know the final project / role /
target_path / request_id / correlation_id. The payload is therefore registered under a
NON-EXECUTABLE sentinel project (no real execute canary targets it) with the sanitized filename as
a provisional allowed target. It is registered as available (consumed=false), WITHOUT reservation,
and is NOT execute-capable on its own -- the existing M5R gating (mode/canary/capability + a
matching submit_coding_job) still governs execution, and a mismatched sentinel binding fails
closed. The final atomic binding to the Hermes-chosen project/target is a later stage, performed
right before the MCP toolcall.
"""
from __future__ import annotations

from typing import Any, Callable, Dict, List, Optional

SENTINEL_PROJECT = "m5t-inbound"        # non-executable placeholder; no canary targets it
_DEFAULT_TARGET = "attachment"


class M5RPayloadRegistrar:
    def __init__(self, *, register_fn: Callable[..., Dict[str, Any]], state_dir: str,
                 provisional_project: str = SENTINEL_PROJECT, ttl_seconds: int = 900) -> None:
        self._register_fn = register_fn
        self._state_dir = state_dir
        self._project = provisional_project
        self._ttl = ttl_seconds

    async def register(self, data: bytes, *, media_type: Optional[str],
                       original_filename: Optional[str], source: str,
                       source_message_reference: Optional[str]) -> Dict[str, Any]:
        target = original_filename or _DEFAULT_TARGET
        targets: List[str] = [target]
        pub = self._register_fn(
            data,
            project=self._project,
            target_paths=targets,
            media_type=media_type or "text/plain",
            ttl_seconds=self._ttl,
            source=source,
            source_message_id=source_message_reference,
            state_dir=self._state_dir,
        )
        return {
            "payload_ref": pub["payload_id"],
            "sha256": pub["sha256"],
            "size_bytes": pub["size_bytes"],
            "media_type": pub["media_type"],
        }
