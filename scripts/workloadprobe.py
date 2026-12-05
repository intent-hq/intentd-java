#!/usr/bin/env python3
"""Workload memory containment (intentd intent-core workload.rs, intent-hq/intent#9809; system.status
workloadContainment). A daemon in a cgroup it does not own alone falls back to oomScoreAdj with a reason: host.exec
starts with oom_score_adj 800 and a mock agent with 500. A daemon alone in a delegated systemd user scope (systemd-run
--user --scope -p Delegate=yes) splits it: system.status reports mode cgroup with the box's memory.max, a host.exec runs
in its own workloads/exec-* leaf and the agent in a workloads/agent-* leaf. Without systemd-run the cgroup part reports
"skipped". Args: binary, scratch dir."""
import json
import os
import shutil
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402


def agent_proc(base_env_key, value):
    for pid in os.listdir("/proc"):
        if not pid.isdigit():
            continue
        try:
            argv = open("/proc/%s/cmdline" % pid, "rb").read().split(b"\0")
            env = open("/proc/%s/environ" % pid, "rb").read().split(b"\0")
        except OSError:
            continue
        if argv and os.path.basename(argv[0].decode()) == "node" and (base_env_key + "=" + value).encode() in env:
            return pid
    return None


def exercise(sock, d):
    call = lambda m, **p: res(Conn(sock).call(m, p))
    out = {}
    status = call("system.status")["workloadContainment"]
    out["status"] = {k: (v if k in ("mode",) else (v is not None) if k != "reason" else bool(v)) for k, v in status.items()}
    ws = call("workspace.create", title="Box")["workspace"]["id"]
    r = call("host.exec", workspaceId=ws, command="sh", args=["-c", "cat /proc/self/oom_score_adj; cat /proc/self/cgroup"])
    lines = r["stdout"].split("\n")
    out["hostExec"] = [lines[0], lines[1].rsplit("/", 1)[-1].split("-")[0] if "/workloads/" in lines[1] else None]
    sub = Conn(sock)
    sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
    sub.events(0.2)
    agent = call("agent.create", workspaceId=ws, provider="mock", name="Boxed")["agent"]["id"]
    call("agent.sendMessage", agentId=agent, workspaceId=ws, content="hello there")
    deadline = time.time() + 60
    while time.time() < deadline:
        if any(e["event"]["data"].get("agentId") == agent for e in sub.events(0.4)):
            break
    pid = agent_proc("INTENTD_WORKLOAD_PROBE", d)
    if pid:
        cg = open("/proc/%s/cgroup" % pid).read().strip()
        out["agent"] = [open("/proc/%s/oom_score_adj" % pid).read().strip(),
                        cg.rsplit("/", 1)[-1].split("-")[0] if "/workloads/" in cg else None]
    else:
        out["agent"] = None
    return out


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    out = {}
    for name in ("shared", "scope"):
        d = os.path.join(scratch, name)
        os.makedirs(os.path.join(d, "home"), exist_ok=True)
        env = dict(os.environ)
        env.update({"PATH": "/usr/bin:/bin", "HOME": os.path.join(d, "home"), "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"),
                    "INTENTD_FILE_WATCH": "0", "INTENTD_WORKLOAD_PROBE": d})
        env.pop("INTENTD_TCP_PORT", None)
        log = open(os.path.join(scratch, name + ".log"), "w")
        if name == "shared":
            proc, sock = start(binary, d, env, log)
            try:
                out[name] = exercise(sock, d)
            finally:
                stop(binary, d, proc)
            continue
        runner = shutil.which("systemd-run")
        env.setdefault("XDG_RUNTIME_DIR", "/run/user/%d" % os.getuid())
        if not runner or subprocess.run([runner, "--user", "--scope", "--quiet", "true"], env=env, capture_output=True).returncode != 0:
            out[name] = "skipped"
            continue
        unit = "intentd-workload-probe-%d" % os.getpid()
        proc = subprocess.Popen([runner, "--user", "--scope", "-p", "Delegate=yes", "--quiet", "--unit=" + unit, binary, "--data-dir", d, "serve"],
                                env=env, stdout=log, stderr=log)
        sock = os.path.join(d, "intentd.sock")
        deadline = time.time() + 30
        while time.time() < deadline and not os.path.exists(sock):
            time.sleep(0.1)
        try:
            out[name] = exercise(sock, d)
        finally:
            stop(binary, d, proc)
    print(json.dumps(out))


if __name__ == "__main__":
    main()
