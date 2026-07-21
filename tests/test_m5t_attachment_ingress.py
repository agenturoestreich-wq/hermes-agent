#!/usr/bin/env python3
"""M5T-1 isolierte Tests: generisches attachment:ingress-Hook-Event.

Lädt die Klon-Dateien via importlib (kein Live-Import, keine Gateway-Instanz, keine
Produktions-Config/-State). Deps von hooks.py werden gestubbt. Nur Mocks/Fixtures/temp.
"""
import asyncio
import importlib.util
import os
import sys
import tempfile
import types
from pathlib import Path

CLONE = os.path.expanduser("~/hermes-agent-m5t")


def load(modname, relpath):
    spec = importlib.util.spec_from_file_location(modname, os.path.join(CLONE, relpath))
    mod = importlib.util.module_from_spec(spec)
    sys.modules[modname] = mod
    spec.loader.exec_module(mod)
    return mod


# --- Deps für hooks.py stubben (keine Produktions-Config) ---
sys.modules.setdefault("hermes_cli", types.ModuleType("hermes_cli"))
_cfg = types.ModuleType("hermes_cli.config")
_cfg.get_hermes_home = lambda: Path(tempfile.mkdtemp(prefix="m5t1-home-"))
sys.modules["hermes_cli.config"] = _cfg
try:
    import yaml  # noqa
except ImportError:
    _y = types.ModuleType("yaml"); _y.safe_load = lambda *a, **k: {}; sys.modules["yaml"] = _y

AI = load("m5t_attachment_ingress", "gateway/attachment_ingress.py")
HOOKS = load("m5t_hooks", "gateway/hooks.py")

PASS = FAIL = 0


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1; print(f"  [PASS] {name}")
    else:
        FAIL += 1; print(f"  [FAIL] {name} {('- ' + detail) if detail else ''}")


def run(coro):
    return asyncio.run(coro)


class FakeDoc:
    def __init__(self, file_name=None, mime_type=None, file_size=None, file_id="AgID", file_unique_id="uq1"):
        self.file_name = file_name; self.mime_type = mime_type; self.file_size = file_size
        self.file_id = file_id; self.file_unique_id = file_unique_id


def build_from_doc(doc, *, caption=None, media_group_id=None, reply_id=None,
                   user_id="42", chat_id="7", message_id="100", update_id="9"):
    """Repliziert exakt die Kontextbildung, die telegram._handle_media_message erzeugt."""
    return AI.AttachmentIngressContext(
        platform="telegram", attachment_kind="document",
        user_id=user_id, chat_id=chat_id, message_id=message_id, update_id=update_id,
        reply_to_message_id=reply_id, media_group_id=media_group_id,
        original_filename=doc.file_name, media_type=doc.mime_type,
        declared_size_bytes=doc.file_size, file_id=doc.file_id,
        file_unique_id=doc.file_unique_id, caption=caption,
    ).to_dict()


def sec_context():
    print("== A. AttachmentIngressContext (Metadaten-only, Vertrag) ==")
    d = build_from_doc(FakeDoc(file_name="pilot_4.md", mime_type="text/markdown", file_size=97),
                       caption="Für executor-lab als pilot_4.md verwenden. Sonst nichts ändern.",
                       media_group_id=None, reply_id=None)
    keys = {"platform", "attachment_kind", "status", "user_id", "chat_id", "session_id",
            "message_id", "update_id", "reply_to_message_id", "media_group_id",
            "original_filename", "media_type", "declared_size_bytes", "file_id",
            "file_unique_id", "caption", "local_file", "untrusted"}
    check("A1 Vertragsfelder vollständig", set(d.keys()) == keys, str(set(d.keys()) ^ keys))
    check("A2 status=detected, kind=document, platform=telegram",
          d["status"] == "detected" and d["attachment_kind"] == "document" and d["platform"] == "telegram")
    check("A3 Metadaten korrekt (name/mime/size/file_id/unique/caption)",
          d["original_filename"] == "pilot_4.md" and d["media_type"] == "text/markdown"
          and d["declared_size_bytes"] == 97 and d["file_id"] == "AgID"
          and d["file_unique_id"] == "uq1" and d["caption"].startswith("Für executor-lab"))
    check("A4 local_file IMMER None (kein Download)", d["local_file"] is None)
    check("A5 untrusted markiert (filename+mime)", set(d["untrusted"]) == {"original_filename", "media_type"})
    check("A6 session_id None am Inbound-Rand (noch nicht zugewiesen)", d["session_id"] is None)

    # Dateiname mit Traversal -> bereinigt auf Basename
    dt = build_from_doc(FakeDoc(file_name="../../etc/passwd", mime_type="x", file_size=1))
    check("A7 Traversal-Dateiname -> Basename (bereinigt)", dt["original_filename"] == "passwd")
    dn = build_from_doc(FakeDoc(file_name="a\x00b.md", mime_type="x", file_size=1))
    check("A8 Nullbyte im Namen entfernt", "\x00" not in (dn["original_filename"] or ""))
    dd = build_from_doc(FakeDoc(file_name=None, mime_type=None, file_size=None))
    check("A9 fehlende Metadaten -> None (kein Crash)",
          dd["original_filename"] is None and dd["media_type"] is None and dd["declared_size_bytes"] is None)
    dmg = build_from_doc(FakeDoc(file_name="x.md", mime_type="text/markdown", file_size=5),
                         media_group_id="mg-123", reply_id="55")
    check("A10 media_group_id + reply_to durchgereicht",
          dmg["media_group_id"] == "mg-123" and dmg["reply_to_message_id"] == "55")


def sec_security():
    print("== B. Sicherheit: keine Bytes/Secrets/URL/Store-Pfade ==")
    d = build_from_doc(FakeDoc(file_name="pilot_4.md", mime_type="text/markdown", file_size=97),
                       caption="x")
    import json
    blob = json.dumps(d)
    forbidden = ["payload.bin", "/cache/", "/.hermes/", "https://api.telegram.org", "bot", "token",
                 "download", "raw_bytes"]
    leaks = [w for w in forbidden if w.lower() in blob.lower()]
    check("B1 keine Bytes/Token/URL/Cache-Pfade im Kontext", leaks == [], str(leaks))
    check("B2 kein 'local_file'-Pfad gesetzt", d["local_file"] is None)
    check("B3 Kontext ist reines Metadaten-dict (kein bytes-Feld)",
          all(not isinstance(v, (bytes, bytearray)) for v in d.values()))


def sec_emit():
    print("== C. emit_attachment_ingress (observe-only, no-op, fehlertolerant) ==")
    calls = []

    class RealishRegistry:  # spiegelt HookRegistry.emit-Semantik
        def __init__(self): self._h = {}
        def register(self, ev, fn): self._h.setdefault(ev, []).append(fn)
        async def emit(self, ev, ctx):
            for fn in self._h.get(ev, []):
                r = fn(ev, ctx)
                if asyncio.iscoroutine(r): await r

    # no-op ohne Registry
    run(AI.emit_attachment_ingress(None, {"x": 1}))
    check("C1 kein Registry -> no-op (kein Crash)", True)

    reg = RealishRegistry()
    reg.register("attachment:ingress", lambda ev, ctx: calls.append((ev, ctx)))
    run(AI.emit_attachment_ingress(reg, {"platform": "telegram"}))
    check("C2 mit Listener -> genau eine Zustellung", len(calls) == 1 and calls[0][0] == "attachment:ingress")

    # Fehler im Handler wird gefangen (Pipeline nie unterbrochen)
    reg2 = RealishRegistry()
    def boom(ev, ctx): raise RuntimeError("listener kaputt")
    reg2.register("attachment:ingress", boom)
    try:
        run(AI.emit_attachment_ingress(reg2, {"platform": "telegram"}))
        ok = True
    except Exception:
        ok = False
    check("C3 Handler-Ausnahme gefangen -> emit wirft nicht", ok)


def sec_hookregistry():
    print("== D. Reale HookRegistry: Grundlagen + Regression ==")
    calls = {"ing": 0, "agent": 0}

    reg = HOOKS.HookRegistry()
    # direkt registrieren (kein discover_and_load -> keine Produktions-hooks-Dir)
    reg._handlers.setdefault("attachment:ingress", []).append(lambda ev, ctx: calls.__setitem__("ing", calls["ing"] + 1))
    reg._handlers.setdefault("agent:start", []).append(lambda ev, ctx: calls.__setitem__("agent", calls["agent"] + 1))

    run(reg.emit("attachment:ingress", {"platform": "telegram"}))
    check("D1 attachment:ingress feuert eigenen Listener", calls["ing"] == 1)
    check("D2 attachment:ingress feuert NICHT agent:start (kein Cross-Talk)", calls["agent"] == 0)

    run(reg.emit("agent:start", {"platform": "telegram"}))
    check("D3 bestehendes Event agent:start unverändert feuerbar", calls["agent"] == 1)

    # unbekanntes Event -> kein Crash, keine Zustellung
    run(reg.emit("does:not:exist", {}))
    check("D4 unbekanntes Event -> kein Crash", True)

    # mehrere Listener in Reihenfolge
    order = []
    reg2 = HOOKS.HookRegistry()
    for i in range(3):
        reg2._handlers.setdefault("attachment:ingress", []).append(
            (lambda n: (lambda ev, ctx: order.append(n)))(i))
    run(reg2.emit("attachment:ingress", {}))
    check("D5 mehrere Listener in Registrierungsreihenfolge", order == [0, 1, 2])

    # Listener-Ausnahme in der realen Registry gefangen (emit läuft weiter)
    reg3 = HOOKS.HookRegistry()
    seen = []
    _lst = reg3._handlers.setdefault("attachment:ingress", [])
    _lst.append(lambda ev, ctx: (_ for _ in ()).throw(RuntimeError("x")))
    _lst.append(lambda ev, ctx: seen.append(1))
    run(reg3.emit("attachment:ingress", {}))
    check("D6 reale Registry fängt Handler-Ausnahme, folgende Handler laufen", seen == [1])

    # Event ist in der Doku dokumentiert (Vertrag sichtbar)
    doc = open(os.path.join(CLONE, "gateway/hooks.py"), encoding="utf-8").read()
    check("D7 attachment:ingress in Event-Doku dokumentiert", "attachment:ingress" in doc)


def sec_wiring():
    print("== E. Verdrahtung (statisch, ohne Live-Runtime) ==")
    base = open(os.path.join(CLONE, "gateway/platforms/base.py"), encoding="utf-8").read()
    tg = open(os.path.join(CLONE, "gateway/platforms/telegram.py"), encoding="utf-8").read()
    run_py = open(os.path.join(CLONE, "gateway/run.py"), encoding="utf-8").read()
    check("E1 base.py: set_hook_registry + _hook_registry-Feld", "def set_hook_registry" in base and "self._hook_registry" in base)
    check("E2 run.py: adapter.set_hook_registry(self.hooks) injiziert", "adapter.set_hook_registry(self.hooks)" in run_py)
    check("E3 telegram.py: emit VOR Download (vor cache_document_from_bytes)",
          tg.index("emit_attachment_ingress(self._hook_registry") < tg.index("cache_document_from_bytes(raw_bytes"))
    check("E4 telegram.py: nur für Dokumente (if msg.document is not None)", "if msg.document is not None:" in tg)
    check("E5 keine M5R-/payload-spezifischen Namen im Hermes-Core",
          "m5r" not in (base + tg + run_py + open(os.path.join(CLONE, 'gateway/attachment_ingress.py')).read()).lower()
          and "payload_ref" not in (base + tg + run_py).lower())


def main():
    sec_context(); sec_security(); sec_emit(); sec_hookregistry(); sec_wiring()
    print(f"\nPASS={PASS} FAIL={FAIL}")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
