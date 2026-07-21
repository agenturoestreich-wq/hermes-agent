"""Generic inbound-attachment ingress hook (event ``attachment:ingress``).

Surfaces METADATA for an inbound attachment at the earliest platform-adapter edge --
after authentication and message/update correlation, but BEFORE any content download or
inclusion of attachment content in the agent/model context.

Platform-agnostic. Carries NO attachment bytes, tokens, download URLs, or local
cache/store paths. ``media_type`` and ``original_filename`` are UNTRUSTED (sender-supplied)
and surfaced as informational metadata only.

Stage note: this stage is observe-only (fires via ``registry.emit``). The context contract
is designed so a later stage can return per-attachment decisions (allow / reject /
replace_attachment / attach_metadata) via ``emit_collect`` -- strictly scoped to the
concrete attachment, never a free rewrite of arbitrary messages.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, List, Optional

ATTACHMENT_INGRESS_EVENT = "attachment:ingress"
_UNTRUSTED_FIELDS = ("original_filename", "media_type")
logger = logging.getLogger(__name__)


def sanitize_filename(name: Optional[str]) -> Optional[str]:
    """Reduce a sender-supplied filename to a safe basename (no dirs/traversal/null bytes)."""
    if not name:
        return None
    base = Path(str(name).replace("\x00", "")).name.strip()
    if not base or base in {".", ".."}:
        return None
    return base


@dataclass
class AttachmentIngressContext:
    """Generic, platform-agnostic metadata for ONE inbound attachment (metadata only)."""

    platform: str
    attachment_kind: str                       # e.g. "document"
    status: str = "detected"                   # this stage: always "detected"
    user_id: Optional[str] = None
    chat_id: Optional[str] = None
    session_id: Optional[str] = None           # not yet assigned at the inbound edge
    message_id: Optional[str] = None
    update_id: Optional[str] = None
    reply_to_message_id: Optional[str] = None
    media_group_id: Optional[str] = None
    original_filename: Optional[str] = None    # UNTRUSTED (sanitized to basename)
    media_type: Optional[str] = None           # UNTRUSTED
    declared_size_bytes: Optional[int] = None
    file_id: Optional[str] = None              # opaque platform file handle
    file_unique_id: Optional[str] = None       # stable platform file identity (NOT a content hash)
    caption: Optional[str] = None
    local_file: Optional[str] = None           # ALWAYS None in this stage (no download)
    untrusted: List[str] = field(default_factory=lambda: list(_UNTRUSTED_FIELDS))

    def __post_init__(self) -> None:
        self.original_filename = sanitize_filename(self.original_filename)
        self.local_file = None                 # enforce: never a local path in this stage

    def to_dict(self) -> dict:
        return {
            "platform": self.platform,
            "attachment_kind": self.attachment_kind,
            "status": self.status,
            "user_id": self.user_id,
            "chat_id": self.chat_id,
            "session_id": self.session_id,
            "message_id": self.message_id,
            "update_id": self.update_id,
            "reply_to_message_id": self.reply_to_message_id,
            "media_group_id": self.media_group_id,
            "original_filename": self.original_filename,
            "media_type": self.media_type,
            "declared_size_bytes": self.declared_size_bytes,
            "file_id": self.file_id,
            "file_unique_id": self.file_unique_id,
            "caption": self.caption,
            "local_file": self.local_file,
            "untrusted": list(self.untrusted),
        }


async def emit_attachment_ingress(registry: Any, context: dict) -> None:
    """Fire the generic ``attachment:ingress`` hook (observe-only in this stage).

    No-op when ``registry`` is None or no listener is registered, so behaviour is unchanged
    for setups without an attachment-ingress hook. Errors are logged and NEVER propagate --
    this stage must not disturb normal message processing (not yet fail-closed).
    """
    if registry is None:
        return
    try:
        await registry.emit(ATTACHMENT_INGRESS_EVENT, context)
    except Exception as e:  # never break the message pipeline
        logger.warning("[attachment:ingress] hook error: %s", e)
