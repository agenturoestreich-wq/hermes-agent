#!/usr/bin/env python3
"""M5T-3 isolierte Tests: opaque_payload-Handler-Ausgang -> internes MessageEvent,
Roh-local_file bei aktiviertem M5T aus dem Modellkontext entfernt (fail-closed, default-OFF).

Lädt Klon-Module via importlib (kein Live-Import, keine Gateway-Instanz, kein Produktions-State).
Nur Mocks/Fixtures/temp. Keine echten Telegram-Downloads, kein MCP, kein Execute.
"""
import asyncio
import importlib.util
import json
import os
import sys
import types

CLONE = os.path.expanduser("~/hermes-agent-m5t")

# --- gateway-Paket stubben, damit `from gateway.attachment_ingress import ...` aufloest ---
_gw = types.ModuleType("gateway")
_gw.__path__ = [os.path.join(CLONE, "gateway")]
sys.modules["gateway"] = _gw


def load(modname, relpath):
    spec = importlib.util.spec_from_file_location(modname, os.path.join(CLONE, relpath))
    mod = importlib.util.module_from_spec(spec)
    sys.modules[modname] = mod
    spec.loader.exec_module(mod)
    return mod


AI = load("gateway.attachment_ingress", "gateway/attachment_ingress.py")
AC = load("gateway.attachment_context", "gateway/attachment_context.py")

PASS = FAIL = 0


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1; print(f"  [PASS] {name}")
    else:
        FAIL += 1; print(f"  [FAIL] {name} {('- ' + detail) if detail else ''}")


def run(coro):
    return asyncio.run(coro)


class FakeEvent:
    """Minimaler MessageEvent-Ersatz (nur die von M5T-3 beruehrten Felder)."""
    def __init__(self):
        self.attachments_metadata = []
        self.media_urls = []
        self.media_types = []


# Pilot-4-charakteristische Bytes (mit #/Backticks) -- duerfen NIE im Kontext/Event/Log erscheinen
PILOT4 = "# Pilot 4\n\nHier ist `code` und **fett**.\n"


def registered_result(ref="pl_deadbeef00112233445566778899aabbccddeeff00112233",
                      name="pilot_4.md", mime="text/markdown", size=97, source="telegram"):
    return {"decision": "registered", "attachment_type": "opaque_payload", "payload_ref": ref,
            "original_filename": name, "media_type": mime, "size_bytes": size,
            "registration_status": "registered", "source": source, "error_code": None,
            # ein boesartiger Handler koennte sha256/bytes/pfad mitliefern -> darf NICHT durchsickern:
            "sha256": "cafe" * 16, "local_file": "/root/.hermes/cache/secret.md",
            "download_url": "https://api.telegram.org/file/botTOKEN/x", "content": PILOT4}


def rejected_result(code="UNAUTHORIZED"):
    return {"decision": "rejected", "source": "telegram", "error_code": code}


def failed_result(code="DOWNLOAD_TIMEOUT"):
    return {"decision": "failed", "source": "telegram", "error_code": code}


# ------------------------------------------------------------------ A. Aktivierungsmodell
def sec_enable():
    print("== A. Aktivierungsmodell (explizit, default-OFF) ==")
    for v in ("", "0", "false", "no", "off", "  ", "nope"):
        os.environ["HERMES_ATTACHMENT_INGRESS_ENABLED"] = v
        check(f"A default/false: '{v}' -> deaktiviert", AC.is_attachment_ingress_enabled() is False)
    for v in ("1", "true", "TRUE", "Yes", "on", " on "):
        os.environ["HERMES_ATTACHMENT_INGRESS_ENABLED"] = v
        check(f"A aktivierbar: '{v}' -> aktiv", AC.is_attachment_ingress_enabled() is True)
    del os.environ["HERMES_ATTACHMENT_INGRESS_ENABLED"]
    check("A unset -> deaktiviert", AC.is_attachment_ingress_enabled() is False)


# ------------------------------------------------------------------ B. decide_ingest_application
def sec_decide():
    print("== B. Entscheidung (registered/rejected/failed/pass, fail-closed) ==")
    r = AC.decide_ingest_application(registered_result(), enabled=True)
    check("B1 registered -> attach + suppress",
          r.decision == "registered" and r.attach_metadata is not None and r.suppress_raw is True)
    check("B2 registered-Metadaten: opaque_payload + payload_ref + untrusted markiert",
          r.attach_metadata["attachment_type"] == "opaque_payload"
          and r.attach_metadata["payload_ref"].startswith("pl_")
          and set(r.attach_metadata["untrusted"]) == {"original_filename", "media_type"})
    check("B3 registered-Metadaten enthalten KEIN sha256/local_file/url/content",
          not any(k in r.attach_metadata for k in ("sha256", "local_file", "download_url", "content")))

    rj = AC.decide_ingest_application(rejected_result(), enabled=True)
    check("B4 rejected -> suppress, Statuseintrag, KEIN payload_ref",
          rj.decision == "rejected" and rj.suppress_raw is True
          and rj.attach_metadata is not None and rj.attach_metadata.get("payload_ref") is None)

    fl = AC.decide_ingest_application(failed_result(), enabled=True)
    check("B5 failed -> suppress, Statuseintrag, leak-freier error_code",
          fl.decision == "failed" and fl.suppress_raw is True
          and fl.attach_metadata.get("error_code") == "DOWNLOAD_TIMEOUT"
          and fl.attach_metadata.get("payload_ref") is None)

    d1 = AC.decide_ingest_application(registered_result(), enabled=False)
    check("B6 deaktiviert -> pass, KEIN attach, KEIN suppress (kein Verhaltenswechsel)",
          d1.decision == "pass" and d1.attach_metadata is None and d1.suppress_raw is False)
    d2 = AC.decide_ingest_application(None, enabled=True)
    check("B7 aktiv aber kein Handler-Result -> pass (kein suppress)",
          d2.decision == "pass" and d2.suppress_raw is False)
    d3 = AC.decide_ingest_application({"decision": "weird"}, enabled=True)
    check("B8 unbekannte decision -> defensiver pass (kein suppress)",
          d3.decision == "pass" and d3.suppress_raw is False)


# ------------------------------------------------------------------ C. apply_ingest_to_event
def sec_apply():
    print("== C. apply_ingest_to_event (Event-Mutation, kein Rohpfad) ==")
    ev = FakeEvent()
    app = AC.apply_ingest_to_event(ev, registered_result(), enabled=True)
    check("C1 registered -> genau ein Metadaten-Eintrag am Event",
          len(ev.attachments_metadata) == 1 and app.suppress_raw is True)
    check("C2 kein local_file/media_urls durch apply gesetzt", ev.media_urls == [] and ev.media_types == [])

    ev2 = FakeEvent()
    AC.apply_ingest_to_event(ev2, registered_result(), enabled=False)
    check("C3 deaktiviert -> keine Metadaten am Event", ev2.attachments_metadata == [])

    # Multi-Attachment: zwei registrierte Dokumente an dasselbe Event
    ev3 = FakeEvent()
    AC.apply_ingest_to_event(ev3, registered_result(ref="pl_aaa" + "0" * 45, name="a.md"), enabled=True)
    AC.apply_ingest_to_event(ev3, registered_result(ref="pl_bbb" + "0" * 45, name="b.md"), enabled=True)
    refs = [m["payload_ref"] for m in ev3.attachments_metadata]
    names = [m["original_filename"] for m in ev3.attachments_metadata]
    check("C4 Multi: zwei Eintraege, stabile Reihenfolge, eindeutige payload_refs",
          len(ev3.attachments_metadata) == 2 and refs[0] != refs[1]
          and names == ["a.md", "b.md"])

    # gemischt: registered + rejected -> beide als Eintrag, nur registered mit payload_ref
    ev4 = FakeEvent()
    AC.apply_ingest_to_event(ev4, registered_result(ref="pl_ok" + "0" * 46), enabled=True)
    AC.apply_ingest_to_event(ev4, rejected_result(), enabled=True)
    check("C5 gemischt registered+rejected: 2 Eintraege, genau 1 mit payload_ref",
          len(ev4.attachments_metadata) == 2
          and sum(1 for m in ev4.attachments_metadata if m.get("payload_ref")) == 1)


# ------------------------------------------------------------------ D. collect_ingest_decision
def sec_collect():
    print("== D. collect_ingest_decision (emit_collect-Kanal) ==")

    class Reg:
        def __init__(self, results): self._r = results
        async def emit_collect(self, ev, ctx):
            assert ev == AI.ATTACHMENT_INGRESS_EVENT
            return list(self._r)

    r = run(AC.collect_ingest_decision(Reg([registered_result()]), {"platform": "telegram"}))
    check("D1 Handler-Result durchgereicht (erstes mit decision)", r and r["decision"] == "registered")
    r2 = run(AC.collect_ingest_decision(Reg([{"noise": 1}, rejected_result()]), {}))
    check("D2 ueberspringt Nicht-Entscheidungen, nimmt erstes mit decision", r2 and r2["decision"] == "rejected")
    check("D3 kein Registry -> None", run(AC.collect_ingest_decision(None, {})) is None)
    check("D4 keine Results -> None", run(AC.collect_ingest_decision(Reg([]), {})) is None)

    class Boom:
        async def emit_collect(self, ev, ctx): raise RuntimeError("hook kaputt")
    check("D5 Hook-Ausnahme gefangen -> None (kein Crash)",
          run(AC.collect_ingest_decision(Boom(), {})) is None)


# ------------------------------------------------------------------ E. render_attachments_metadata
def sec_render():
    print("== E. Kontext-Rendering (Referenz statt Bytes) ==")
    ev = FakeEvent()
    AC.apply_ingest_to_event(ev, registered_result(), enabled=True)
    txt = AC.render_attachments_metadata(ev.attachments_metadata)
    check("E1 registered gerendert: payload_ref + filename + size + status",
          "payload_ref: pl_" in txt and "pilot_4.md" in txt and "size_bytes: 97" in txt
          and "status: registered" in txt)
    check("E2 kein Dateiinhalt/Pilot-4-Bytes im Kontext", "`code`" not in txt and "**fett**" not in txt)
    check("E3 kein Store-/Cache-Pfad, keine URL, kein Token im Kontext",
          all(s not in txt for s in ["/cache/", "/.hermes/", "payload.bin", "https://", "botTOKEN", "token"]))
    check("E4 kein sha256 im Kontext", "cafecafe" not in txt and "sha256" not in txt.lower())
    check("E5 filename/media_type als untrusted markiert", "(untrusted)" in txt)

    empty = AC.render_attachments_metadata([])
    check("E6 leere Liste -> None", empty is None)
    check("E7 None -> None", AC.render_attachments_metadata(None) is None)

    rj = FakeEvent(); AC.apply_ingest_to_event(rj, failed_result("REGISTRAR_FAILED"), enabled=True)
    rtxt = AC.render_attachments_metadata(rj.attachments_metadata)
    check("E8 failed gerendert: Statushinweis + Code, KEIN payload_ref/pl_",
          "could not be accepted" in rtxt and "REGISTRAR_FAILED" in rtxt and "pl_" not in rtxt)

    # Multi-Render
    mv = FakeEvent()
    AC.apply_ingest_to_event(mv, registered_result(ref="pl_x" + "0" * 46, name="x.md"), enabled=True)
    AC.apply_ingest_to_event(mv, registered_result(ref="pl_y" + "0" * 46, name="y.md"), enabled=True)
    mtxt = AC.render_attachments_metadata(mv.attachments_metadata)
    check("E9 Multi-Render: beide Dateinamen + beide refs, Reihenfolge stabil",
          "x.md" in mtxt and "y.md" in mtxt and mtxt.index("x.md") < mtxt.index("y.md"))


# ------------------------------------------------------------------ F. Leak-Gesamtpruefung
def sec_leak():
    print("== F. Leak-Gesamtpruefung (Event + Kontext) ==")
    ev = FakeEvent()
    AC.apply_ingest_to_event(ev, registered_result(), enabled=True)
    blob = json.dumps(ev.attachments_metadata) + (AC.render_attachments_metadata(ev.attachments_metadata) or "")
    forbidden = ["`code`", "**fett**", "\\u0000", "payload.bin", "/cache/", "/.hermes/",
                 "https://api.telegram.org", "botTOKEN", "cafecafe", "sha256"]
    leaks = [w for w in forbidden if w.lower() in blob.lower()]
    check("F1 keine Bytes/Pfad/URL/Token/Hash in Event+Kontext", leaks == [], str(leaks))
    check("F2 Event-Metadaten sind reine JSON-Skalar-dicts (keine bytes)",
          all(not isinstance(v, (bytes, bytearray)) for m in ev.attachments_metadata for v in m.values()))


# ------------------------------------------------------------------ G. Verdrahtung (statisch)
def sec_wiring():
    print("== G. Verdrahtung (statisch, ohne Live-Runtime) ==")
    base = open(os.path.join(CLONE, "gateway/platforms/base.py"), encoding="utf-8").read()
    tg = open(os.path.join(CLONE, "gateway/platforms/telegram.py"), encoding="utf-8").read()
    run_py = open(os.path.join(CLONE, "gateway/run.py"), encoding="utf-8").read()
    check("G1 base.py: MessageEvent-Feld attachments_metadata", "attachments_metadata: List[dict]" in base)
    check("G2 telegram.py: Suppress-Flag initialisiert", "_m5t_suppress_document = False" in tg)
    check("G3 telegram.py: aktivierbarer Entscheidungs-Pfad (collect_ingest_decision)",
          "collect_ingest_decision(" in tg and "is_attachment_ingress_enabled()" in tg
          and "apply_ingest_to_event(event" in tg)
    check("G4 telegram.py: Download-Zweig durch Suppress-Flag geschuetzt",
          "elif msg.document and not _m5t_suppress_document:" in tg)
    check("G5 telegram.py: observe-only nur noch im else-Zweig (Rueckwaertskompat)",
          tg.count("await emit_attachment_ingress(self._hook_registry, _ingress_ctx)") == 1
          and "# observe-only (unchanged behaviour when M5T is not activated)" in tg)
    check("G6 telegram.py: Media-Group fuehrt attachments_metadata mit",
          "existing.attachments_metadata.extend(event.attachments_metadata)" in tg)
    check("G7 run.py: rendert attachments_metadata in message_text",
          "render_attachments_metadata(event.attachments_metadata)" in run_py
          and 'getattr(event, "attachments_metadata", None)' in run_py)
    # Entscheidung faellt VOR dem Download (Suppress muss vor cache_document_from_bytes stehen)
    check("G8 telegram.py: Entscheidung/Suppress VOR Download (cache_document_from_bytes)",
          tg.index("_m5t_suppress_document = _ingest_app.suppress_raw")
          < tg.index("cache_document_from_bytes(raw_bytes"))
    # Generischer Core bleibt frei von Store-/Execute-Spezifika
    ac_src = open(os.path.join(CLONE, "gateway/attachment_context.py"), encoding="utf-8").read()
    _ac_imp = " ".join(l for l in ac_src.splitlines() if l.strip().startswith(("import ", "from "))).lower()
    check("G9 attachment_context.py generisch: kein Store/Dispatcher/MCP/Execute-Import",
          not any(w in _ac_imp for w in ["store", "payload_store", "dispatch", "mcp", "submit_coding",
                                         "runner", "capability", "m5r", "execute"]))
    check("G10 run.py: kein Rohpfad wenn suppress (DOCUMENT-Note bleibt an media_urls gebunden)",
          "if event.media_urls and event.message_type == MessageType.DOCUMENT:" in run_py)


def main():
    sec_enable(); sec_decide(); sec_apply(); sec_collect(); sec_render(); sec_leak(); sec_wiring()
    print(f"\nPASS={PASS} FAIL={FAIL}")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
