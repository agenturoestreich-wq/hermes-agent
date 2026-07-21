"""Generic attachment-context integration for the ``attachment:ingress`` hook (activation stage).

Wires the OUTPUT of a registered ``attachment:ingress`` handler into the internal MessageEvent:
when M5T is activated and a handler returns a decision, the attachment's opaque_payload REFERENCE
(never its bytes, local path, or download URL) is attached as structured metadata, and the raw
local file is suppressed from the later agent/model context (fail-closed -- no silent fallback).

Default-OFF: without activation (or without a registered handler) behaviour is exactly as before.
Platform- and store-agnostic: this module knows only the generic ingest-result shape and the
generic MessageEvent field ``attachments_metadata``. It carries no store/dispatcher/mcp/execute
specifics and never decides project/role/task/target -- that stays with Hermes.
"""
from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from typing import Any, Dict, List, Optional

from gateway.attachment_ingress import ATTACHMENT_INGRESS_EVENT

logger = logging.getLogger(__name__)

_ENABLE_ENV = "HERMES_ATTACHMENT_INGRESS_ENABLED"
_TRUTHY = {"1", "true", "yes", "on"}

# Decisions a handler may return (mirrors AttachmentIngestResult.decision).
DECISION_PASS = "pass"
DECISION_REGISTERED = "registered"
DECISION_REJECTED = "rejected"
DECISION_FAILED = "failed"


def is_attachment_ingress_enabled() -> bool:
    """True only when M5T is explicitly activated via the environment. Default: False."""
    return os.environ.get(_ENABLE_ENV, "").strip().lower() in _TRUTHY


async def collect_ingest_decision(registry: Any, context: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """Fire the generic ``attachment:ingress`` decision channel and return the first handler
    result that carries a ``decision`` (or ``None`` if no registry / no handler / error).

    Errors never propagate. ``None`` means the hook did not yield a decision -> the caller treats
    it as ``pass`` (unchanged behaviour); the fail-closed suppression applies only to explicitly
    handled decisions (registered/rejected/failed).
    """
    if registry is None:
        return None
    try:
        results = await registry.emit_collect(ATTACHMENT_INGRESS_EVENT, context)
    except Exception as e:   # never break message processing
        logger.warning("[attachment:ingress] decision hook error: %s", e)
        return None
    for r in results or []:
        if isinstance(r, dict) and r.get("decision"):
            return r
    return None


@dataclass
class IngestApplication:
    decision: str                                # pass | registered | rejected | failed
    attach_metadata: Optional[Dict[str, Any]]    # opaque_payload metadata to attach, or None
    suppress_raw: bool                           # remove the raw local_file from the model context


def _registered_metadata(result: Dict[str, Any]) -> Dict[str, Any]:
    # The payload_ref is the OPAQUE handle the agent later passes to the coding tool. No bytes, no
    # store/cache path, no download URL, and NO sha256 (never a model-controllable authority hash).
    return {
        "attachment_type": result.get("attachment_type") or "opaque_payload",
        "source": result.get("source"),
        "payload_ref": result.get("payload_ref"),
        "original_filename": result.get("original_filename"),   # UNTRUSTED suggested name
        "media_type": result.get("media_type"),                 # UNTRUSTED
        "size_bytes": result.get("size_bytes"),
        "registration_status": result.get("registration_status") or "registered",
        "untrusted": ["original_filename", "media_type"],
    }


def _status_metadata(result: Dict[str, Any], decision: str) -> Dict[str, Any]:
    # rejected/failed: NO payload_ref, NO filename/bytes -- only a leak-free status so the agent can
    # tell the user the attachment could not be accepted.
    return {
        "attachment_type": "opaque_payload",
        "source": result.get("source"),
        "payload_ref": None,
        "registration_status": decision,
        "error_code": result.get("error_code"),
    }


def decide_ingest_application(result: Optional[Dict[str, Any]], *, enabled: bool) -> IngestApplication:
    """Map a handler result + activation flag to how the MessageEvent should be adjusted.

    Fail-closed: when M5T is enabled and a handler HANDLED the attachment (registered/rejected/
    failed), the raw local_file is ALWAYS suppressed -- there is no silent fallback to handing the
    raw file to the model. ``pass`` (disabled, no handler, or an unknown decision) leaves the event
    untouched (existing behaviour).
    """
    if not enabled or not result:
        return IngestApplication(DECISION_PASS, None, False)
    decision = result.get("decision")
    if decision == DECISION_REGISTERED:
        return IngestApplication(DECISION_REGISTERED, _registered_metadata(result), True)
    if decision in (DECISION_REJECTED, DECISION_FAILED):
        return IngestApplication(decision, _status_metadata(result, decision), True)
    return IngestApplication(DECISION_PASS, None, False)   # unknown -> defensive pass


def apply_ingest_to_event(event: Any, result: Optional[Dict[str, Any]], *, enabled: bool) -> IngestApplication:
    """Apply the decision to ``event``: attach opaque_payload metadata (if any) to
    ``event.attachments_metadata``. Returns the IngestApplication so the platform adapter can
    suppress the raw download when ``suppress_raw`` is set. Never places bytes, local paths, or
    download URLs on the event.
    """
    app = decide_ingest_application(result, enabled=enabled)
    if app.attach_metadata is not None:
        meta = getattr(event, "attachments_metadata", None)
        if meta is None:
            meta = []
            setattr(event, "attachments_metadata", meta)
        meta.append(app.attach_metadata)
    return app


def render_attachments_metadata(items: Optional[List[Dict[str, Any]]]) -> Optional[str]:
    """Render opaque_payload metadata as a compact, structured note for the agent context.

    Contains ONLY the opaque reference + descriptive metadata: no file content, no local/store/
    cache path, no download URL, no token. Returns ``None`` for an empty list.
    """
    if not items:
        return None
    lines: List[str] = [
        "Trusted attachment(s) received (opaque payload reference -- no file content is included):"
    ]
    for m in items:
        status = m.get("registration_status")
        if status == "registered":
            lines += [
                "- type: %s" % (m.get("attachment_type") or "opaque_payload"),
                "  payload_ref: %s" % m.get("payload_ref"),
                "  filename (untrusted): %s" % m.get("original_filename"),
                "  media_type (untrusted): %s" % m.get("media_type"),
                "  size_bytes: %s" % m.get("size_bytes"),
                "  status: registered",
            ]
        else:
            lines.append(
                "- an attachment could not be accepted (status: %s, code: %s)"
                % (status, m.get("error_code"))
            )
    return "\n".join(lines)
