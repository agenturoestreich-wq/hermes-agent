#!/usr/bin/env python3
"""M5T-5b Produktivpfad-Stub (§14): über die ECHTE Factory + echte CLI, ohne Sonderverdrahtung.

Realer Pfad: create_live_attachment_handler -> register in echte HookRegistry -> emit_collect ->
LiveAttachmentIngestHandler -> echter TelegramDownloadPort (Fake-PTB-Bot) -> echte CLI (Childprozess)
-> Sentinel-Registrierung + Retention -> MessageEvent (M5T-3) -> Reducer (M5T-4) -> echter
submission_core (Rebind-Trigger liest den vom CLI geschriebenen Retention-Record) -> M5R-Dry-Run
-> byteidentische Materialisierung. Kein Claude, kein Execute, temporaerer State.
"""
import asyncio
import importlib.util
import json
import os
import sys
import types

CLONE = os.path.expanduser("~/hermes-agent-m5t")
WT = os.path.expanduser("~/hermes-executor-m5t")

# --- Klon-gateway als schlankes Paket stubben ---
_gw = types.ModuleType("gateway"); _gw.__path__ = [os.path.join(CLONE, "gateway")]; sys.modules["gateway"] = _gw
# hooks.py-Deps stubben
sys.modules.setdefault("hermes_cli", types.ModuleType("hermes_cli"))
import tempfile as _tf
from pathlib import Path as _P
_cfg = types.ModuleType("hermes_cli.config"); _cfg.get_hermes_home = lambda: _P(_tf.mkdtemp(prefix="m5t5b-")); sys.modules["hermes_cli.config"] = _cfg
try:
    import yaml  # noqa
except ImportError:
    _y = types.ModuleType("yaml"); _y.safe_load = lambda *a, **k: {}; sys.modules["yaml"] = _y


def load(mod, rel):
    spec = importlib.util.spec_from_file_location(mod, os.path.join(CLONE, rel))
    m = importlib.util.module_from_spec(spec); sys.modules[mod] = m; spec.loader.exec_module(m); return m


AI = load("gateway.attachment_ingress", "gateway/attachment_ingress.py")
AC = load("gateway.attachment_context", "gateway/attachment_context.py")
load("gateway.attachment_trusted_ingest", "gateway/attachment_trusted_ingest.py")
LW = load("gateway.attachment_live_wiring", "gateway/attachment_live_wiring.py")
HOOKS = load("gateway.hooks", "gateway/hooks.py")

os.environ.setdefault("HX_ENTRY_LIB", os.path.join(WT, "entrypoint"))
sys.path.insert(0, WT); sys.path.insert(0, os.path.join(WT, "mcp")); sys.path.insert(0, os.path.join(WT, "tests"))
from payload import store, retention                 # noqa: E402
import submission_core as SC                          # noqa: E402
import m5h_submission as H                            # noqa: E402
import test_m5t4_skill_opaque_payload as M4           # noqa: E402

CLI = os.path.join(WT, "entrypoint", "hermes-executor-payload-ingress")
PILOT4 = ("# M5H Pilot 4\n\n`pilot_4.py` enthält eine kleine Funktion zur Erzeugung einer "
          "Pilot-Bezeichnung.\n").encode("utf-8")
LEAK = ["`pilot_4.py`", "Pilot-Bezeichnung", "M5H Pilot 4"]
PASS = FAIL = 0


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1; print(f"  [PASS] {name}")
    else:
        FAIL += 1; print(f"  [FAIL] {name} {('- ' + detail) if detail else ''}")


class FakeFile:
    def __init__(self, data): self._d = data
    async def download_as_bytearray(self): return bytearray(self._d)


class FakeBot:
    def __init__(self, data=PILOT4, fail=False): self._d = data; self._fail = fail
    async def get_file(self, file_id):
        if self._fail: raise RuntimeError("telegram down")
        return FakeFile(self._d)


class Ev:
    def __init__(self): self.attachments_metadata = []; self.media_urls = []; self.media_types = []


def make_handler(sd, *, bot, allow={"424242"}):
    return LW.create_live_attachment_handler(
        bot_provider=lambda: bot, allowed_user_ids=allow, cli_path=CLI, payload_lib=WT,
        python_exe=sys.executable, state_dir=sd, ttl_seconds=900)


def ctx(**over):
    d = dict(platform="telegram", attachment_kind="document", user_id="424242", chat_id="777",
             message_id="100", update_id="9", original_filename="pilot_4.md", media_type="text/markdown",
             declared_size_bytes=len(PILOT4), file_id="fid1", file_unique_id="uq1",
             caption="Lege diese Datei im Projekt executor-lab als pilot_4.md ab. Ändere sonst nichts.")
    d.update(over)
    return AI.AttachmentIngressContext(**d).to_dict()


def sec_factory():
    print("== §14 Produktivpfad-Stub (echte Factory) ==")
    sd = H.mkstate(mode="dispatcher-dry-run")
    hooks = HOOKS.HookRegistry()
    handler = make_handler(sd, bot=FakeBot())
    reg1 = LW.register_attachment_ingress(hooks, handler)
    reg2 = LW.register_attachment_ingress(hooks, handler)   # idempotent
    check("F1 Handler genau einmal registriert (idempotent)", reg1 is True and reg2 is False
          and len(hooks._handlers.get(AI.ATTACHMENT_INGRESS_EVENT, [])) == 1)

    # emit_collect -> echter Handler -> Download(FakeBot) -> echte CLI -> Sentinel+Retention
    results = asyncio.run(hooks.emit_collect(AI.ATTACHMENT_INGRESS_EVENT, ctx()))
    res = next((r for r in results if isinstance(r, dict) and r.get("decision")), None)
    check("F2 registered ueber echte Factory+CLI", res and res["decision"] == "registered" and res["payload_ref"].startswith("pl_"))
    pref = res["payload_ref"]
    check("F3 Payload byteidentisch im Store", store.read_bytes(pref, state_dir=sd) == PILOT4)
    check("F4 Retention-Record vom CLI geschrieben (nicht manuell)",
          os.path.isfile(os.path.join(retention.retention_dir(sd), pref + ".json")))
    m0 = json.loads(open(os.path.join(store.store_dir(sd), pref, "metadata.json")).read())
    check("F5 unter Sentinel m5t-inbound", m0["bound_project"] == "m5t-inbound")
    check("F6 Handler-Ergebnis ohne Bytes", all(x not in json.dumps(res) for x in LEAK))

    # MessageEvent (M5T-3): opaque_payload, kein local_file
    ev = Ev(); AC.apply_ingest_to_event(ev, res, enabled=True)
    agent_ctx = AC.render_attachments_metadata(ev.attachments_metadata) or ""
    check("F7 MessageEvent opaque_payload, kein local_file/media_urls", len(ev.attachments_metadata) == 1 and ev.media_urls == [])
    check("F8 Agentenkontext ohne Bytes/Pfade", all(x not in agent_ctx for x in LEAK) and "/cache/" not in agent_ctx)

    # Reducer (M5T-4) -> files[]
    mapped = M4.map_attachments_to_files(ev.attachments_metadata, ["pilot_4.md"])
    check("F9 genau ein files[]-Eintrag {path,payload_ref}", mapped.get("files") and len(mapped["files"]) == 1
          and mapped["files"][0]["payload_ref"] == pref)

    # echter submission_core: Rebind-Trigger liest den CLI-Retention-Record -> Bindung -> dry-run
    task = "Lege die bereitgestellte Datei am gewünschten Zielpfad ab. Ändere sonst nichts."
    r = H.sub({"project": "executor-lab", "task": task, "role": "implement", "request_id": "fs1",
               "files": [{"path": "pilot_4.md", "payload_ref": pref}]}, sd)
    check("F10 Rebind im Serverpfad -> resolved/studio/kein Execute",
          r["status"] == "resolved" and r.get("selected_host") == "studio" and r.get("mode") == "dispatcher-dry-run")
    m1 = json.loads(open(os.path.join(store.store_dir(sd), pref, "metadata.json")).read())
    check("F11 Payload atomar auf executor-lab/pilot_4.md rebound", m1["bound_project"] == "executor-lab" and m1["allowed_target_paths"] == ["pilot_4.md"])
    check("F12 kein Payload im task / in Response", all(x not in task for x in LEAK) and all(x not in json.dumps(r) for x in LEAK))

    # Runner-Direct-Materialisierung byteidentisch
    repo = H.mkstate(); os.makedirs(os.path.join(repo, "executor-lab"), exist_ok=True)
    mat = store.materialize(pref, repo_root=repo, project="executor-lab", target_path="pilot_4.md", state_dir=sd)
    on_disk = open(os.path.join(repo, "executor-lab", "pilot_4.md"), "rb").read()
    check("F13 byteidentisch materialisiert (# / Backticks / Unicode / LF)", on_disk == PILOT4 and mat["sha256"] == m1["sha256"])


def sec_authz_failclosed():
    print("== Autorisierung + Fail-closed (echte Factory) ==")
    # unautorisierter User -> rejected, keine Payload
    sd = H.mkstate(mode="dispatcher-dry-run"); hooks = HOOKS.HookRegistry()
    LW.register_attachment_ingress(hooks, make_handler(sd, bot=FakeBot(), allow={"111"}))
    res = next((r for r in asyncio.run(hooks.emit_collect(AI.ATTACHMENT_INGRESS_EVENT, ctx())) if r.get("decision")), None)
    check("A1 unautorisierter User -> rejected, kein payload_ref", res["decision"] == "rejected" and not res.get("payload_ref"))
    check("A2 keine Payload/Retention angelegt", len(os.listdir(os.path.join(sd, "payloads"))) == 0 if os.path.isdir(os.path.join(sd, "payloads")) else True)
    ev = Ev(); AC.apply_ingest_to_event(ev, res, enabled=True)
    check("A3 rejected -> suppress, kein local_file", ev.media_urls == [] and len(ev.attachments_metadata) == 1)

    # Download-Fehler -> failed, fail-closed (kein Rohpfad)
    sd2 = H.mkstate(mode="dispatcher-dry-run"); hooks2 = HOOKS.HookRegistry()
    LW.register_attachment_ingress(hooks2, make_handler(sd2, bot=FakeBot(fail=True)))
    res2 = next((r for r in asyncio.run(hooks2.emit_collect(AI.ATTACHMENT_INGRESS_EVENT, ctx())) if r.get("decision")), None)
    check("A4 Download-Fehler -> failed", res2["decision"] == "failed" and str(res2.get("error_code", "")).startswith("DOWNLOAD"))
    ev2 = Ev(); app = AC.apply_ingest_to_event(ev2, res2, enabled=True)
    check("A5 failed -> suppress_raw (kein local_file im Modell)", app.suppress_raw is True and ev2.media_urls == [])

    # §8: aktiviert + kein Handler-Result -> decide bleibt pass? Der Telegram-Adapter schaerft das;
    #     hier pruefen wir das apply-Verhalten fuer failed (fail-closed vorhanden).
    check("A6 kein Bytes-Leak in Fehlerergebnissen", all(x not in json.dumps(res2) for x in LEAK))


def main():
    sec_factory(); sec_authz_failclosed()
    print(f"\nPASS={PASS} FAIL={FAIL}")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
