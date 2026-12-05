#!/usr/bin/env python3
"""exitReason memoryLimit (intentd host_exec.rs memory_limit_reason, script_ops.rs, terminal_ops.rs emit_exit): a
second daemon of the binary under test, alone in a delegated systemd user scope (as workloadprobe.py) with
agents.workloadMemoryMaxMb = 256, runs a command that needs about 1 GiB. host.exec answers exitReason memoryLimit, a
command-mode script run reports exitReason memoryLimit and the error "killed: workload memory limit", and a terminal
whose program is killed the same way carries it on terminal:exit; a command that fits has none. Without systemd-run
the probe reports "skipped". Args: binary, scratch dir."""
import base64
import json
import os
import shutil
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersrestartprobe import stop  # noqa: E402

HOG = "/usr/bin/python3 -c 'x = bytearray(1200 * 1024 * 1024); x[::4096] = b\"a\" * len(x[::4096])'"


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    with open(os.path.join(d, "config.toml"), "w") as f:
        f.write("[agents]\nworkloadMemoryMaxMb = 256\n")
    env = dict(os.environ)
    env.update({"PATH": "/usr/bin:/bin", "HOME": os.path.join(d, "home"), "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"),
                "INTENTD_FILE_WATCH": "0"})
    env.pop("INTENTD_TCP_PORT", None)
    env.setdefault("XDG_RUNTIME_DIR", "/run/user/%d" % os.getuid())
    runner = shutil.which("systemd-run")
    if not runner or subprocess.run([runner, "--user", "--scope", "--quiet", "true"], env=env, capture_output=True).returncode != 0:
        print(json.dumps("skipped"))
        return
    log = open(os.path.join(scratch, "daemon.log"), "w")
    unit = "intentd-oom-probe-%d" % os.getpid()
    proc = subprocess.Popen([runner, "--user", "--scope", "-p", "Delegate=yes", "--quiet", "--unit=" + unit, binary, "--data-dir", d, "serve"],
                            env=env, stdout=log, stderr=log)
    sock = os.path.join(d, "intentd.sock")
    deadline = time.time() + 30
    while time.time() < deadline:
        try:
            Conn(sock).call("system.status", {})
            break
        except OSError:
            time.sleep(0.2)
    out = {}
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        out["containment"] = call("system.status")["workloadContainment"].get("mode")
        repo = os.path.join(scratch, "repo")
        genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
        subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
        subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "--allow-empty", "-m", "c0"], env=genv, check=True)
        ws = call("workspace.create", title="OOM", repositoryPath=repo, skipWorktree=True)["workspace"]["id"]
        hog = call("host.exec", workspaceId=ws, command="/bin/sh", args=["-c", HOG], timeoutMs=60000)
        fits = call("host.exec", workspaceId=ws, command="/bin/sh", args=["-c", "exit 3"], timeoutMs=60000)
        out["hostExec"] = [hog.get("exitReason"), hog.get("exitCode") != 0, fits.get("exitReason"), fits.get("exitCode")]
        call("script.create", workspaceId=ws, name="hog", command=HOG, mode="command", scriptId="oom-1", purpose="saved")
        run = call("script.run", workspaceId=ws, scriptId="oom-1")
        last = call("script.get", workspaceId=ws, scriptId="oom-1").get("lastRun") or {}
        out["script"] = [last.get("exitReason"), last.get("error"), run.get("exitCode") if isinstance(run, dict) else run]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["terminal:exit"], "workspaceId": ws})
        term = call("terminal.create", workspaceId=ws, command="/bin/sh", cols=80, rows=24)["terminalId"]
        call("terminal.write", terminalId=term, data=base64.b64encode((HOG + "; exit 1\n").encode()).decode())
        exit_data = None
        end = time.time() + 60
        while time.time() < end and exit_data is None:
            for e in sub.events(0.5):
                if e["event"]["type"] == "terminal:exit" and e["event"]["data"].get("terminalId") == term:
                    exit_data = e["event"]["data"]
        out["terminal"] = (exit_data or {}).get("exitReason")
    finally:
        stop(binary, d, proc)
    print(json.dumps(out))


if __name__ == "__main__":
    main()
