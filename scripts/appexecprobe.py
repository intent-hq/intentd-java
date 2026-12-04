#!/usr/bin/env python3
"""Intent apps, privileged step 3: app.exec.run (output, exit codes and signals, shell calls,
stdin, cwd modes, timeouts, output caps, the sanitized environment, scope / request / secret
refusals, the two-call cap) and the prompt-each-time policy answered through
app.pendingPermissions / app.respondPermission. Args: sock, scratch dir."""
import json
import os
import shutil
import sys
import tempfile
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from applibprobe import bundle, manifest  # noqa: E402


def main():
    c = Conn(sys.argv[1])
    res = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    os.makedirs(sys.argv[2], exist_ok=True)
    root = tempfile.mkdtemp(prefix="appexec-")
    real = os.path.realpath(root)
    for d in ["work", "other", "bundle"]:
        os.makedirs(os.path.join(root, d), exist_ok=True)
    cmds = ["echo", "printenv", "cat", "pwd", "sleep", "nosuchcmd-xyz", "/bin/sh"]
    perms = {"level": 3, "features": ["exec", "fsRead", "secrets"],
             "scopes": {"exec": {"commands": cmds, "allowShell": True, "cwdMode": "approved-dirs"},
                        "fs": {"read": [root + "/work"]}, "secrets": {"names": ["API_KEY"], "bindings": {"API_KEY": {"commands": ["cat"]}}}}}
    bundle(os.path.join(root, "bundle"), "app", manifest(id="exec-app", permissions=perms))
    ws = call("workspace.create", title="Exec", repositoryPath=os.path.join(root, "bundle"), skipWorktree=True)["workspace"]["id"]
    h = call("app.install", workspaceId=ws, path="app")["app"]["bundleHash"]
    grant = {"exec": {"commands": cmds, "allowShell": True, "cwdMode": "approved-dirs"}, "fs": {"read": [root + "/work"]}, "secrets": {"names": ["API_KEY"]}}
    feats = ["exec", "fsRead", "secrets"]
    call("app.approve", appId="exec-app", bundleHash=h, level=3, features=feats, grantedScopes=grant, executionPolicy={"exec": "auto"}, riskAcknowledged=True)
    sess = call("app.session.open", appId="exec-app")
    conns = []

    def attach(tok):
        a = Conn(sys.argv[1])
        a.call("app.session.attach", {"token": tok})
        conns.append(a)
        return lambda m, **p: res(a.call(m, p))

    acall = attach(sess["token"])
    keep = lambda r: {k: r[k] for k in ["exitCode", "signal", "stdout", "stderr", "timedOut", "truncated"]} if isinstance(r, dict) else r
    run = lambda **p: keep(acall("app.exec.run", **p))
    out = {}
    out["basic"] = [run(command="echo", args=["hello", "world"]), run(command="/bin/sh", args=["-c", "echo err >&2; exit 7"]),
                    run(command="echo $((1+2)); exit 3", shell=True), run(command="kill -TERM $$", shell=True),
                    run(command="cat", stdin="piped in"), run(command="echo 'héllo wörld'", shell=True, maxOutputBytes=2),
                    run(command="sleep", args=["5"], timeoutMs=1000)]
    env = acall("app.exec.run", command="printenv", env={"FOO": "bar"})["stdout"]
    names = set(line.split("=", 1)[0] for line in env.splitlines())
    allowed = {"PATH", "HOME", "USER", "LOGNAME", "SHELL", "LANG", "TZ", "TMPDIR", "TERM", "FOO"}
    out["env"] = [sorted(n for n in names if n not in allowed and not n.startswith("LC_")), all(k in names for k in ["FOO", "PATH", "TERM"])]
    out["envValues"] = [line for line in env.splitlines() if line.startswith(("TERM=", "FOO="))]
    out["cwd"] = [run(command="pwd", cwd=root + "/work")["stdout"], run(command="pwd", cwd=root + "/other"),
                  run(command="pwd", cwd=root + "/missing"), run(command="pwd", cwd="relative")]
    temp = acall("app.exec.run", command="pwd")["stdout"].strip()
    out["tempCwd"] = [os.path.basename(temp).startswith("intent-app-exec-"), os.path.exists(temp)]
    out["refusals"] = [run(command="ls"), run(command="nosuchcmd-xyz"), run(command="echo", env={"LD_PRELOAD": "x"}),
                       run(command="echo", env={"1BAD": "x"}), run(command="echo hi", shell=True, args=["x"]), run(command="a b"),
                       run(command=""), run(), run(command="echo", timeoutMs=500), run(command="echo", maxOutputBytes=0),
                       run(command="cat", secretEnv={"KEY": "OTHER"}), run(command="echo", secretEnv={"KEY": "API_KEY"}),
                       run(command="cat", secretEnv={"KEY": "API_KEY"}), run(command="cat", secretEnv={"LD_PRELOAD": "API_KEY"})]
    results = []
    threads = [threading.Thread(target=lambda: results.append(attach(sess["token"])("app.exec.run", command="sleep", args=["2"])["exitCode"])) for _ in range(2)]
    for t in threads:
        t.start()
    time.sleep(0.6)
    out["cap"] = run(command="echo", args=["third"])
    for t in threads:
        t.join()
    out["capDone"] = results
    call("app.approve", appId="exec-app", bundleHash=h, level=3, features=feats, grantedScopes=grant, executionPolicy={"exec": "prompt-each-time"}, riskAcknowledged=True)
    sess2 = call("app.session.open", appId="exec-app")
    bcall = attach(sess2["token"])
    answers = []

    def answer(kind):
        for _ in range(100):
            reqs = call("app.pendingPermissions", appId="exec-app")["requests"]
            if reqs:
                r = reqs[0]
                shape = [sorted(r), r["title"], r["description"].replace(real, "<S>").replace(root, "<S>"), r["riskLevel"], [o["id"] for o in r["options"]]]
                outcome = {"outcome": "selected", "optionId": "allow_once"} if kind == "allow" else {"outcome": "cancelled"}
                answers.append([shape, call("app.respondPermission", requestId=r["requestId"], outcome=outcome)])
                return
            time.sleep(0.1)
        answers.append("no prompt")

    for kind in ["allow", "deny"]:
        t = threading.Thread(target=answer, args=(kind,))
        t.start()
        r = bcall("app.exec.run", command="echo", args=["prompted"], cwd=root + "/work")
        t.join()
        answers.append(keep(r))
    out["prompts"] = answers
    audit = call("app.audit.list", appId="exec-app", limit=500)["entries"]
    out["audit"] = sorted(set((e["action"], e["outcome"], e["code"]) for e in audit))
    out["auditSummary"] = [e["summary"].replace(real, "<S>").replace(root, "<S>") for e in audit if e["action"] == "prompt-answer"]
    call("app.uninstall", appId="exec-app")
    shutil.rmtree(root, ignore_errors=True)
    print(json.dumps(out).replace(real, "<S>").replace(root, "<S>").replace(ws, "WS"))


if __name__ == "__main__":
    main()
