#!/usr/bin/env python3
"""Private agent temp folders (intentd agent_tmp.rs, in the baseline) on a second daemon of the binary under test.
Every local agent process gets TMPDIR, TMP and TEMP pointed at its own owner-only folder under a per-daemon root
(intentd-tmp-<hash of the data dir>, here under INTENTD_TEST_AGENT_TMP_BASE, a Java-only seam). Two agents never
share it; a relaunch of the same agent finds the files it left; deleting an agent removes its folder; archiving the
workspace removes the others once their process ends (archive keeps idle processes); a folder idle past seven days and
a reclaim leftover are removed at startup. Args: binary, scratch dir."""
import json
import os
import stat
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402


def agent_envs(base):
    """The environments of the mock agent processes of the daemon that uses `base`."""
    out = []
    for pid in os.listdir("/proc"):
        if not pid.isdigit():
            continue
        try:
            argv = open("/proc/%s/cmdline" % pid, "rb").read().split(b"\0")
            raw = open("/proc/%s/environ" % pid, "rb").read().split(b"\0")
        except OSError:
            continue
        env = dict(x.decode(errors="replace").split("=", 1) for x in raw if b"=" in x)
        if env.get("INTENTD_TEST_AGENT_TMP_BASE") == base and argv and os.path.basename(argv[0].decode()) == "node":
            try:
                env["@cwd"] = os.path.realpath(os.readlink("/proc/%s/cwd" % pid))
            except OSError:
                env["@cwd"] = None
            out.append(env)
    return out


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    base = os.path.join(scratch, "tmpbase")
    os.makedirs(base, exist_ok=True)
    env = dict(os.environ)
    env.update({"PATH": "/usr/bin:/bin", "HOME": os.path.join(d, "home"), "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"),
                "INTENTD_FILE_WATCH": "0", "INTENTD_TEST_AGENT_TMP_BASE": base})
    env.pop("INTENTD_TCP_PORT", None)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    ids = {}
    # The Assistant's spawn folder (<data-dir>/chief-cwd) is emptied at startup.
    chief_dir = os.path.join(d, "chief-cwd")
    os.makedirs(os.path.join(chief_dir, "leftover-dir"), exist_ok=True)
    open(os.path.join(chief_dir, "leftover.txt"), "w").write("x")
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)
        ws = ids["WS"] = call("workspace.create", title="Temps")["workspace"]["id"]

        def turn(agent):
            call("agent.sendMessage", agentId=agent, workspaceId=ws, content="hello there")
            deadline = time.time() + 60
            while time.time() < deadline:
                if any(e["event"]["data"].get("agentId") == agent for e in sub.events(0.3)):
                    return True
            return False

        out["chiefSwept"] = sorted(os.listdir(chief_dir)) if os.path.isdir(chief_dir) else None
        chief = ids["CHIEF"] = call("agent.create", workspaceId="__chief__", provider="mock", name="Chief")["agent"]["id"]
        call("agent.sendMessage", agentId=chief, workspaceId="__chief__", content="hello there")
        deadline = time.time() + 60
        while time.time() < deadline:
            if any(e["event"]["data"].get("agentId") == chief for e in sub.events(0.3)):
                break
        chief_envs = agent_envs(base)
        out["chiefCwd"] = [[e["@cwd"] == os.path.realpath(chief_dir), e["TMPDIR"].startswith(base)] for e in chief_envs]
        call("agent.delete", agentId=chief, workspaceId="__chief__")
        time.sleep(1.0)
        a = ids["A"] = call("agent.create", workspaceId=ws, provider="mock", name="Ann")["agent"]["id"]
        b = ids["B"] = call("agent.create", workspaceId=ws, provider="mock", name="Ben")["agent"]["id"]
        out["turns"] = [turn(a), turn(b)]
        envs = agent_envs(base)
        dirs = sorted({e["TMPDIR"] for e in envs})
        roots = sorted(os.listdir(base))
        out["layout"] = [len(dirs), all(e["TMPDIR"] == e.get("TMP") == e.get("TEMP") for e in envs), len(roots),
                         roots[0].startswith("intentd-tmp-") if roots else None,
                         [os.path.dirname(x) == os.path.join(base, roots[0]) and os.path.basename(x).startswith("a-") for x in dirs] if roots else None,
                         [oct(stat.S_IMODE(os.stat(x).st_mode)) for x in dirs],
                         oct(stat.S_IMODE(os.stat(os.path.join(base, roots[0])).st_mode)) if roots else None]
        root = os.path.join(base, roots[0]) if roots else None
        # A file Ann leaves survives her relaunch (agent.stop, then a new turn).
        before = set(os.listdir(root)) if root else set()
        call("agent.stop", agentId=a, workspaceId=ws)
        time.sleep(0.5)
        # The folders are keyed by agent: find Ann's by a marker written through her old folder name.
        for x in dirs:
            open(os.path.join(x, "marker-" + os.path.basename(x)), "w").write("x")
        out["relaunch"] = [turn(a), sorted(os.listdir(root)) == sorted(before)]
        # Deleting Ben removes his folder; archiving the workspace removes Ann's.
        call("agent.delete", agentId=b, workspaceId=ws)
        deadline = time.time() + 15
        while time.time() < deadline and len(os.listdir(root)) == len(before):
            time.sleep(0.2)
        out["afterDelete"] = len([n for n in os.listdir(root) if n.startswith("a-")])
        call("workspace.archive", workspaceId=ws)
        time.sleep(1.0)
        # Archive interrupts turns but keeps the idle process, which still holds Ann's folder.
        out["afterArchive"] = len([n for n in os.listdir(root) if n.startswith("a-")])
    finally:
        stop(binary, d, proc)
    # The daemon's stop ended Ann's process, so her archived folder went with it.
    out["afterStop"] = len([n for n in os.listdir(root) if n.startswith("a-")])
    # An idle folder older than seven days and a reclaim leftover are swept at the next start; a fresh one stays.
    old = os.path.join(root, "a-0000000000aa")
    os.makedirs(old)
    t = time.time() - 8 * 86400
    os.utime(old, (t, t))
    os.makedirs(os.path.join(root, ".reclaim-000000000000"))
    os.makedirs(os.path.join(root, "a-0000000000bb"))
    proc, sock = start(binary, d, env, log)
    stop(binary, d, proc)
    out["sweep"] = sorted(os.listdir(root))
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()
