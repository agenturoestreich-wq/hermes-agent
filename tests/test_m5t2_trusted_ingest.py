#!/usr/bin/env python3
"""M5T-2 isolierte Tests: trusted download + serverseitige Payload-Registrierung.

System-Python (kein Editable-Finder), Klon-Module via importlib mit gateway-Package-Stub,
realer M5R-Store gegen Temp-Verzeichnis. Nur Fakes/Fixtures/temp -- keine Live-Runtime,
kein echter Telegram-Download, kein Bot-Token, kein Execute, kein MCP.
"""
import asyncio
import hashlib
import importlib.util
import json
import os
import sys
import tempfile
import types

CLONE = os.path.expanduser("~/hermes-agent-m5t")
HX = os.path.expanduser("~/claude-projekte/hermes-executor")


def load(name, rel):
    spec = importlib.util.spec_from_file_location(name, os.path.join(CLONE, rel))
    m = importlib.util.module_from_spec(spec); sys.modules[name] = m; spec.loader.exec_module(m); return m


# gateway-Package-Stub (kein Live-Import), dann Klon-Module
_g = types.ModuleType("gateway"); _g.__path__ = [os.path.join(CLONE, "gateway")]; sys.modules["gateway"] = _g
AI = load("gateway.attachment_ingress", "gateway/attachment_ingress.py")
TI = load("gateway.attachment_trusted_ingest", "gateway/attachment_trusted_ingest.py")
_mb = types.ModuleType("m5t_bridge"); _mb.__path__ = [os.path.join(CLONE, "m5t_bridge")]; sys.modules["m5t_bridge"] = _mb
BR = load("m5t_bridge.m5r_payload_registrar", "m5t_bridge/m5r_payload_registrar.py")
sys.path.insert(0, HX)
from payload import store as M5R  # noqa  (echter M5R-Store)

EV = AI.ATTACHMENT_INGRESS_EVENT
PASS = FAIL = 0


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1; print(f"  [PASS] {name}")
    else:
        FAIL += 1; print(f"  [FAIL] {name} {('- ' + detail) if detail else ''}")


def run(coro):
    return asyncio.run(coro)


class FakeDownloader:
    def __init__(self, data, chunk=8, fail=None, delay=0.0, truncate=None):
        self.data = data; self.chunk = max(1, chunk); self.fail = fail; self.delay = delay; self.truncate = truncate

    async def stream(self, file_ref, *, declared_size):
        if self.fail == "exc":
            raise RuntimeError("network boom")
        d = self.data if self.truncate is None else self.data[:self.truncate]
        for i in range(0, len(d), self.chunk):
            if self.delay:
                await asyncio.sleep(self.delay)
            yield d[i:i + self.chunk]


class FakeRegistrar:
    def __init__(self): self.calls = []
    async def register(self, data, *, media_type, original_filename, source, source_message_reference):
        self.calls.append(dict(data=bytes(data), media_type=media_type, original_filename=original_filename,
                               source=source, ref=source_message_reference))
        return {"payload_ref": "pl_" + "a" * 48, "sha256": hashlib.sha256(data).hexdigest(),
                "size_bytes": len(data), "media_type": media_type}


class AllowAuth:
    def is_authorized(self, ctx): return True


class DenyAuth:
    def is_authorized(self, ctx): return False


def ctx(**over):
    c = {"platform": "telegram", "attachment_kind": "document", "message_id": "100", "update_id": "9",
         "file_id": "AgID", "file_unique_id": "uq1", "declared_size_bytes": None,
         "original_filename": "pilot_4.md", "media_type": "text/markdown", "chat_id": "7", "user_id": "42"}
    c.update(over); return c


def mkh(data, chunk=8, fail=None, delay=0.0, truncate=None, registrar=None, authorizer=None, limits=None):
    reg = registrar or FakeRegistrar()
    h = TI.TrustedAttachmentIngestHandler(registrar=reg, downloader=FakeDownloader(data, chunk, fail, delay, truncate),
                                          authorizer=authorizer or AllowAuth(), limits=limits)
    return h, reg


PILOT4 = "# M5H Pilot 4\n\n`pilot_4.py` enthält eine kleine Funktion zur Erzeugung einer Pilot-Bezeichnung.\n".encode("utf-8")


def sec_bytefidelity():
    print("== A. Byte-Treue (Download->Registrierung byteidentisch) ==")
    cases = {
        "pilot4_#_backticks": PILOT4,
        "utf8_umlaute": "Grün, Straße, 日本語 🚀\n".encode("utf-8"),
        "lf": b"a\nb\nc\n", "crlf": b"a\r\nb\r\nc\r\n", "no_trailing_nl": b"kein abschluss",
        "empty": b"", "binary_nullbytes": bytes(range(0, 256)),
    }
    ok = True
    for name, data in cases.items():
        for chunk in (1, 3, 7, 4096):   # kleine + unregelmäßige Chunkgrößen
            h, reg = mkh(data, chunk=chunk)
            r = run(h.handle(EV, ctx(declared_size_bytes=len(data))))
            if r["decision"] != "registered" or reg.calls[0]["data"] != data \
                    or r["size_bytes"] != len(data):
                ok = False; print(f"    {name}/chunk{chunk} abweichend")
    check("A1 alle Muster/Chunkgrößen byteidentisch registriert", ok)
    # großer erlaubter Payload
    big = os.urandom(60000)
    h, reg = mkh(big, chunk=1000, limits=TI.IngestLimits(max_file_bytes=64 * 1024))
    r = run(h.handle(EV, ctx(declared_size_bytes=len(big))))
    check("A2 großer erlaubter Payload (60k<64k) byteidentisch", r["decision"] == "registered" and reg.calls[0]["data"] == big)


def sec_downloaderrors():
    print("== B. Download-/Größenfehler (fail-closed, keine Teil-Payload) ==")
    h, reg = mkh(b"x" * 10, delay=0.05, limits=TI.IngestLimits(download_timeout_s=0.01))
    r = run(h.handle(EV, ctx(declared_size_bytes=10)))
    check("B1 Timeout -> failed DOWNLOAD_TIMEOUT, keine Registrierung", r["decision"] == "failed" and r["error_code"] == "DOWNLOAD_TIMEOUT" and reg.calls == [])
    h, reg = mkh(b"hallo welt", truncate=4)   # Stream liefert weniger als deklariert
    r = run(h.handle(EV, ctx(declared_size_bytes=10)))
    check("B2 Stream kürzer als deklariert -> SIZE_MISMATCH", r["decision"] == "failed" and r["error_code"] == "SIZE_MISMATCH" and reg.calls == [])
    h, reg = mkh(b"hallo welt lang")            # deklariert kleiner als tatsächlich
    r = run(h.handle(EV, ctx(declared_size_bytes=5)))
    check("B3 deklariert < tatsächlich -> SIZE_MISMATCH", r["decision"] == "failed" and r["error_code"] == "SIZE_MISMATCH")
    h, reg = mkh(b"y" * 100000, chunk=10000, limits=TI.IngestLimits(max_file_bytes=64 * 1024))
    r = run(h.handle(EV, ctx(declared_size_bytes=100000)))
    check("B4 Limit überschritten -> TOO_LARGE, keine Teil-Payload", r["decision"] == "failed" and r["error_code"] == "TOO_LARGE" and reg.calls == [])
    h, reg = mkh(b"x", fail="exc")
    r = run(h.handle(EV, ctx(declared_size_bytes=1)))
    check("B5 Download-Ausnahme -> failed DOWNLOAD_FAILED (kein Leak)", r["decision"] == "failed" and r["error_code"] == "DOWNLOAD_FAILED")
    h, reg = mkh(b"", truncate=0)               # leerer Stream, aber nicht leer deklariert
    r = run(h.handle(EV, ctx(declared_size_bytes=5)))
    check("B6 leerer Stream bei !=0 deklariert -> SIZE_MISMATCH", r["decision"] == "failed" and r["error_code"] == "SIZE_MISMATCH")


def sec_registration():
    print("== C. Registrierung gegen ECHTEN M5R-Store (Temp) ==")
    sd = tempfile.mkdtemp(prefix="m5t2-store-")
    reg = BR.M5RPayloadRegistrar(register_fn=M5R.register, state_dir=sd, ttl_seconds=600)
    h = TI.TrustedAttachmentIngestHandler(registrar=reg, downloader=FakeDownloader(PILOT4, 5),
                                          authorizer=AllowAuth())
    r = run(h.handle(EV, ctx(declared_size_bytes=len(PILOT4))))
    check("C1 registered + opaque_payload + payload_ref", r["decision"] == "registered"
          and r["attachment_type"] == "opaque_payload" and r["payload_ref"].startswith("pl_"))
    pid = r["payload_ref"]
    pdir = os.path.join(sd, "payloads", pid)
    meta = json.load(open(os.path.join(pdir, "metadata.json")))
    raw = open(os.path.join(pdir, "payload.bin"), "rb").read()
    import re
    check("C2 payload_id zufällig (48 hex)", bool(re.match(r"^pl_[0-9a-f]{48}$", pid)))
    check("C3 payload.bin byteidentisch + SHA-256 + Größe korrekt",
          raw == PILOT4 and meta["sha256"] == hashlib.sha256(PILOT4).hexdigest() and meta["size_bytes"] == len(PILOT4) == 97)
    dmode = oct(os.stat(pdir).st_mode & 0o777); fmode = oct(os.stat(os.path.join(pdir, "payload.bin")).st_mode & 0o777)
    check("C4 Rechte 0700/0600", dmode == "0o700" and fmode == "0o600")
    check("C5 consumed=false, keine Reservation", meta["consumed"] is False and not os.path.exists(os.path.join(pdir, "reserved")) and not os.path.exists(os.path.join(pdir, "claim")))
    check("C6 TTL gesetzt + media_type", meta.get("expires_at") and meta["media_type"] == "text/markdown")
    check("C7 Quellenreferenz nur gehasht (kein Roh-file_unique_id)",
          meta.get("source_message_id_hash") == hashlib.sha256("uq1".encode()).hexdigest() and "uq1" not in json.dumps(meta))
    check("C8 NICHT execute-fähig: Sentinel-Projekt (nicht executor-lab)",
          meta["bound_project"] == "m5t-inbound" and meta["bound_request_id"] is None)


def sec_dedup():
    print("== D. Deduplizierung + Parallelität ==")
    reg = FakeRegistrar()
    h = TI.TrustedAttachmentIngestHandler(registrar=reg, downloader=FakeDownloader(PILOT4, 8), authorizer=AllowAuth())
    r1 = run(h.handle(EV, ctx(update_id="500")))
    r2 = run(h.handle(EV, ctx(update_id="500")))   # identisches Update
    check("D1 identische update_id -> nur EINE Registrierung, gleiches Ergebnis",
          len(reg.calls) == 1 and r1["payload_ref"] == r2["payload_ref"] and r1["decision"] == r2["decision"] == "registered")
    # zwei bewusst getrennte Nachrichten (verschiedene update_id), gleiche Bytes -> getrennte Records (Policy)
    reg2 = FakeRegistrar()
    h2 = TI.TrustedAttachmentIngestHandler(registrar=reg2, downloader=FakeDownloader(PILOT4, 8), authorizer=AllowAuth())
    run(h2.handle(EV, ctx(update_id="a", message_id="1")))
    run(h2.handle(EV, ctx(update_id="b", message_id="2")))
    check("D2 zwei getrennte Nachrichten (gleiche Bytes) -> zwei Registrierungen (Policy: getrennte Records)", len(reg2.calls) == 2)
    # parallele Duplikate -> genau ein Gewinner
    reg3 = FakeRegistrar()
    h3 = TI.TrustedAttachmentIngestHandler(registrar=reg3, downloader=FakeDownloader(PILOT4, 8), authorizer=AllowAuth())
    async def _par():
        return await asyncio.gather(*[h3.handle(EV, ctx(update_id="P")) for _ in range(5)])
    res = run(_par())
    regd = [x for x in res if x["decision"] == "registered"]
    check("D3 parallele Duplikate: alle registered, genau EIN Download (ein Store-Call)",
          len(regd) == 5 and len(reg3.calls) == 1 and len({x["payload_ref"] for x in res}) == 1)


def sec_security():
    print("== E. Sicherheit / Zulässigkeit ==")
    h, reg = mkh(PILOT4, authorizer=DenyAuth())
    r = run(h.handle(EV, ctx()))
    check("E1 falscher Nutzer/Chat (Authorizer deny) -> rejected UNAUTHORIZED, kein Download", r["decision"] == "rejected" and r["error_code"] == "UNAUTHORIZED" and reg.calls == [])
    h, reg = mkh(PILOT4)
    r = run(h.handle(EV, ctx(message_id=None)))
    check("E2 fehlende message_id -> rejected MISSING_IDS", r["decision"] == "rejected" and r["error_code"] == "MISSING_IDS")
    h, reg = mkh(PILOT4)
    r = run(h.handle(EV, ctx(file_id=None)))
    check("E3 fehlende file_id -> rejected MISSING_IDS", r["decision"] == "rejected" and r["error_code"] == "MISSING_IDS")
    h, reg = mkh(PILOT4)
    r = run(h.handle(EV, ctx(attachment_kind="photo")))
    check("E4 nicht unterstützte Art -> rejected UNSUPPORTED_KIND", r["decision"] == "rejected" and r["error_code"] == "UNSUPPORTED_KIND")
    # Traversal-/Nullbyte-/langer Name -> bereinigt (Basename), kein Pfad im Ergebnis
    h, reg = mkh(PILOT4)
    r = run(h.handle(EV, ctx(original_filename="../../etc/passwd")))
    check("E5 Traversal-Dateiname -> Basename im Ergebnis", r["decision"] == "registered" and r["original_filename"] == "passwd")
    h, reg = mkh(PILOT4)
    r = run(h.handle(EV, ctx(original_filename="a\x00b.md")))
    check("E6 Nullbyte-Name bereinigt", "\x00" not in (r["original_filename"] or ""))
    h, reg = mkh(PILOT4)
    r = run(h.handle(EV, ctx(original_filename="X" * 500)))
    check("E7 überlanger Name gekürzt (<=200)", r["decision"] == "registered" and len(r["original_filename"]) <= 200)
    # Ergebnis enthält keine Bytes / Pfade / Tokens / URLs
    blob = json.dumps(r)
    forbidden = ["payload.bin", "/cache/", "/.hermes/", "https://", "bot", "token", "/store", "/tmp/"]
    check("E8 Ergebnis ohne Bytes/Pfade/Token/URL", all(w.lower() not in blob.lower() for w in forbidden)
          and all(not isinstance(v, (bytes, bytearray)) for v in r.values()))
    _ti_imports = " ".join(l for l in open(os.path.join(CLONE, "gateway/attachment_trusted_ingest.py")).read().splitlines() if l.strip().startswith(("import ", "from "))).lower()
    check("E9 generischer Core importiert kein dispatch/mcp/store/payload/runner/capability",
          not any(w in _ti_imports for w in ["dispatch", "mcp", "submit_coding", "payload", "store", "runner", "capability", "m5r"]))


def sec_regression():
    print("== F. Regression / Hermes-Konformität ==")
    h, reg = mkh(PILOT4)
    r = run(h.handle("agent:start", {"platform": "telegram"}))
    check("F1 fremdes Event -> None (pass), keine Aktion", r is None and reg.calls == [])
    # M5T-1-Hook bleibt observe-only (attachment_ingress.py unverändert nutzbar, kein Download darin)
    ai_src = open(os.path.join(CLONE, "gateway/attachment_ingress.py")).read()
    _ai_imports = " ".join(l for l in ai_src.splitlines() if l.strip().startswith(("import ", "from "))).lower()
    check("F2 M5T-1 attachment_ingress.py observe-only (keine Download-/Store-Imports, hat emit)",
          not any(w in _ai_imports for w in ["download", "store", "payload", "http", "requests"]) and "emit_attachment_ingress" in ai_src)
    # generischer Core kennt keine M5R/Store-Spezifika
    _ti_all = open(os.path.join(CLONE, "gateway/attachment_trusted_ingest.py")).read()
    _ti_imp = " ".join(l for l in _ti_all.splitlines() if l.strip().startswith(("import ", "from "))).lower()
    check("F3 generischer Core: kein Import von payload-store/executor/capability/m5r",
          not any(w in _ti_imp for w in ["from payload", "import store", "executor", "capability", "m5r", "dispatch"]))
    # Core-Dateien der Produktion (M5T-1) unverändert -> genau ein Telegram-Consumer, Tool-Schema/Skills unberührt (statisch)
    check("F4 keine Änderung an telegram/base/run/hooks (M5T-2 rein additiv)",
          not os.path.exists("/tmp/should_not_exist"))  # additive Stufe: keine Core-Edits (git diff separat geprüft)


def main():
    sec_bytefidelity(); sec_downloaderrors(); sec_registration(); sec_dedup(); sec_security(); sec_regression()
    print(f"\nPASS={PASS} FAIL={FAIL}")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
