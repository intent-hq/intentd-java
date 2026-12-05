#!/usr/bin/env python3
"""The managed Unsloth servers (intentd unsloth_server.rs + pool.rs + unsloth_switch.rs, PROTOCOL §5.37) on a second
daemon of the binary under test, with a fake `unsloth` CLI (`run` serves /v1/models that needs the minted key and is
ready after a short load; `start opencode --no-launch` writes the generated opencode.json), a fake `opencode` that
records OPENCODE_CONFIG_CONTENT and runs the mock ACP agent, and a loopback Hugging Face stub
(INTENTD_TEST_HF_API_BASE). Checks the catalog rows and fit filter, a start with launch progress and the best-fitting
quant, the endpoint in the opencode config, unsloth.status, the switch confirmation, a confirmed switch that stops the
other model, and unsloth.stop. Args: binary, scratch dir."""
import http.server
import json
import os
import shutil
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

FAKE_UNSLOTH = r'''#!/usr/bin/python3 -I
import http.server, json, os, sys, time
args = sys.argv[1:]
with open(os.environ["UNSLOTH_FAKE_LOG"], "a") as f:
    f.write(json.dumps(args) + "\n")
if args[:1] == ["run"]:
    port = int(args[args.index("-p") + 1])
    model = args[args.index("--model") + 1]
    ready_at = time.time() + 1.5
    class H(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            ok = self.headers.get("Authorization") == "Bearer sk-fake-%d" % port and time.time() >= ready_at
            self.send_response(200 if ok else 401)
            self.end_headers()
            self.wfile.write(b"{}")
        def log_message(self, *a):
            pass
    print("Unsloth Studio serving %s on %d" % (model, port), flush=True)
    http.server.HTTPServer(("127.0.0.1", port), H).serve_forever()
elif args[:2] == ["start", "opencode"]:
    url = os.environ["UNSLOTH_STUDIO_URL"]
    port = url.rsplit(":", 1)[1]
    repo = args[args.index("--model") + 1]
    d = os.path.join(os.environ["HOME"], ".unsloth", "studio", "auth", "agents", "opencode")
    os.makedirs(d, exist_ok=True)
    with open(os.path.join(d, "opencode.json"), "w") as f:
        json.dump({"provider": {"unsloth-studio": {"options": {"baseURL": url + "/v1", "apiKey": "sk-fake-" + port},
                   "models": {repo: {"name": repo.split("/")[-1], "limit": {"context": 32768, "output": 4096}}}}},
                   "compaction": {"reserved": 2048}}, f)
    print("minted", flush=True)
else:
    sys.exit(2)
'''


def total_ram():
    for line in open("/proc/meminfo"):
        if line.startswith("MemTotal:"):
            return int(line.split()[1]) * 1024
    return 0


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    d = os.path.join(scratch, "d")
    home = os.path.join(d, "home")
    os.makedirs(home, exist_ok=True)
    bindir = os.path.join(scratch, "bin")
    os.makedirs(bindir)
    log = os.path.join(scratch, "unsloth.log")
    node = shutil.which("node")
    files = {
        "unsloth": FAKE_UNSLOTH,
        "node": "#!/bin/sh\nexec '" + node + "' \"$@\"\n",
        "opencode": "#!/bin/sh\n[ \"$1\" = --version ] && { echo 1.19.6; exit 0; }\n"
                    "printf '%s' \"$OPENCODE_CONFIG_CONTENT\" > \"$UNSLOTH_FAKE_LOG.opencode-$$\"\n"
                    "exec '" + node + "' '" + os.path.join(ROOT, "scripts", "mock-acp-agent.mjs") + "'\n",
    }
    for name, body in files.items():
        path = os.path.join(bindir, name)
        with open(path, "w") as fh:
            fh.write(body)
        os.chmod(path, 0o755)

    ram = total_ram()
    big = int(ram * 0.4)  # fits the 70% fit rule alone, but 3x of it overflows the pool budget
    listings = {
        "unsloth/tiny-1B-GGUF": [{"rfilename": "tiny-1B-Q4_K_M.gguf", "size": 500_000_000},
                                 {"rfilename": "tiny-1B-Q8_0.gguf", "size": 1_000_000_000},
                                 {"rfilename": "tiny-1B-BF16.gguf", "size": 2_000_000_000},
                                 {"rfilename": "README.md", "size": 10}],
        "unsloth/huge-2B-GGUF": [{"rfilename": "Q4_K_M/huge-2B-Q4_K_M-00001-of-00002.gguf", "size": big // 2},
                                 {"rfilename": "Q4_K_M/huge-2B-Q4_K_M-00002-of-00002.gguf", "size": big - big // 2}],
    }
    catalog = [
        {"id": "unsloth/tiny-1B-GGUF", "downloads": 1234567, "trendingScore": 5, "pipeline_tag": "text-generation",
         "gguf": {"total": 1_000_000_000}},
        {"id": "unsloth/huge-2B-GGUF", "downloads": 10, "trendingScore": 1, "gguf": {"total": 2_000_000_000}},
        {"id": "unsloth/giant-9000B-GGUF", "downloads": 99, "gguf": {"total": 9_000_000_000_000}},
        {"id": "unsloth/img-1B-GGUF", "downloads": 50, "pipeline_tag": "text-to-image"},
        {"id": "unsloth/secret-1B-GGUF", "private": True},
    ]
    hits = []

    class HF(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            hits.append(self.path.split("?")[0])
            if self.path.startswith("/api/models?"):
                body = json.dumps(catalog).encode()
            elif self.path.startswith("/api/models/"):
                repo = self.path[len("/api/models/"):].split("?")[0]
                body = json.dumps({"siblings": listings.get(repo, [])}).encode()
            else:
                self.send_response(404)
                self.end_headers()
                return
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *a):
            pass

    hf = http.server.ThreadingHTTPServer(("127.0.0.1", 0), HF)
    threading.Thread(target=hf.serve_forever, daemon=True).start()

    env = dict(os.environ)
    env.update({"PATH": bindir + os.pathsep + "/usr/bin:/bin", "HOME": home,
                "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"), "INTENTD_FILE_WATCH": "0",
                "INTENTD_TEST_HF_API_BASE": "http://127.0.0.1:%d" % hf.server_address[1],
                "UNSLOTH_FAKE_LOG": log, "MOCK_AGENT_BEHAVIOR": json.dumps({"response": "ok"})})
    for k in ("INTENTD_TCP_PORT", "MOCK_AGENT_SESSION_MCP", "CLAUDE_CONFIG_DIR"):
        env.pop(k, None)
    dlog = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    proc, sock = start(binary, d, env, dlog)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        raw = lambda m, **p: Conn(sock).call(m, p)
        cat = call("models.list", providerId="unsloth", forceRefresh=True)
        out["catalog"] = [[m["id"], m["name"], m.get("description")] for m in (cat.get("models") or [])]
        out["catalogWarning"] = cat.get("warning")
        out["idle"] = call("unsloth.status")
        ws = call("workspace.create", title="Unsloth")["workspace"]["id"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle", "agent:failed", "agent:stream:status"]})
        sub.events(0.2)

        def turn(agent, text, **extra):
            r = raw("agent.sendMessage", agentId=agent, workspaceId=ws, content=text, **extra)
            seen = []
            if "error" in r:
                return r["error"], seen
            deadline = time.time() + 90
            while time.time() < deadline:
                batch = [e["event"] for e in sub.events(0.5) if e["event"]["data"].get("agentId") == agent]
                seen.extend(batch)
                if any(e["type"] in ("agent:idle", "agent:failed") for e in batch):
                    break
            return None, seen

        a = call("agent.create", workspaceId=ws, provider="unsloth", model="unsloth/tiny-1B-GGUF", name="Tiny")["agent"]["id"]
        err, seen = turn(a, "hello")
        out["first"] = [err, [e["type"] for e in seen if e["type"] != "agent:stream:status"][-1:],
                        [[e["data"].get("phase"), e["data"].get("level"), e["data"].get("message")] for e in seen
                         if e["type"] == "agent:stream:status" and e["data"].get("phase") == "launch"]]
        runs = [json.loads(l) for l in open(log)]
        out["cli"] = [r[:3] + r[3:4] if r[0] == "run" else r for r in runs]
        cfgs = sorted(f for f in os.listdir(scratch) if f.startswith("unsloth.log.opencode-"))
        cfg = json.loads(open(os.path.join(scratch, cfgs[-1])).read()) if cfgs else None
        if cfg:
            block = cfg["provider"]["unsloth-studio"]
            out["opencodeConfig"] = [sorted(cfg), block["npm"], block["name"], block["options"]["baseURL"].endswith("/v1"),
                                     block["options"]["apiKey"].startswith("sk-fake-"), block["models"], cfg["model"],
                                     cfg["small_model"], cfg.get("compaction"), cfg["permission"]]
        st = call("unsloth.status")
        out["status"] = [st.get("running"), st.get("repoId"), st.get("phase"), st.get("attachedAgentCount"),
                         st.get("stopByModel"), isinstance(st.get("pid"), int), st.get("port") == 8888 or isinstance(st.get("port"), int),
                         [[s["repoId"], s["phase"], s["attachedAgentCount"]] for s in st.get("servers", [])],
                         sorted(st)]
        b = call("agent.create", workspaceId=ws, provider="unsloth", model="unsloth/huge-2B-GGUF", name="Huge")["agent"]["id"]
        err, _ = turn(b, "switch please")
        if err:
            data = err.get("data") or {}
            agents = [[x["agentId"] == a, x["agentName"], x["workspaceTitle"]] for x in data.get("agents", [])]
            out["refused"] = [err["code"], data.get("code"), data.get("currentModel"), data.get("requestedModel"),
                              data.get("unloadedModels"), agents, err["message"].split(";")[0]]
        else:
            out["refused"] = None
        err, seen = turn(b, "switch please", messageMetadata={"confirmUnslothModelSwitch": True, "kind": "x"})
        out["confirmed"] = [err, [e["type"] for e in seen if e["type"] != "agent:stream:status"][-1:],
                            [e["data"].get("message") for e in seen if e["type"] == "agent:stream:status"
                             and e["data"].get("level") == "warning"]]
        conv = call("agent.getConversation", agentId=b)["messages"]
        out["storedMetadata"] = [m.get("metadata", {}).get("kind") for m in conv if m["role"] == "user"][-1:] + \
            [any("confirmUnslothModelSwitch" in json.dumps(m.get("metadata")) for m in conv)]
        st = call("unsloth.status")
        out["afterSwitch"] = [st.get("repoId"), [s["repoId"] for s in st.get("servers", [])]]
        out["stop"] = [call("unsloth.stop", repoId="unsloth/huge-2B-GGUF"), call("unsloth.stop", repoId="unsloth/huge-2B-GGUF"),
                       call("unsloth.stop"), raw("unsloth.stop", repoId=5).get("error", {}).get("code")]
        out["stopped"] = [call("unsloth.status").get("running")]
        out["hf"] = sorted(set(hits))
    finally:
        stop(binary, d, proc)
        hf.shutdown()
    print(json.dumps(out))


if __name__ == "__main__":
    main()
