#!/usr/bin/env python3
"""Auggie's sign-in check in host.providerAuthStatus (intentd provider_auth.rs: the registry's `token print` on the
generic exit-code arm, checkAuggie-parity resolution): a fake `auggie` found through ~/.augment/bin reports signed in
by exit 0 and signed out by exit 1 (its printed token is never read); context.auggiePath wins over
providers.paths.auggie; a missing auggie stays unknown. Never runs a real provider CLI. Args: binary, scratch dir."""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402


def write(path, body):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as fh:
        fh.write(body)
    os.chmod(path, 0o755)


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    d = os.path.join(scratch, "d")
    home = os.path.join(d, "home")
    os.makedirs(home, exist_ok=True)
    state = os.path.join(scratch, "signed")
    log = os.path.join(scratch, "auggie.log")
    managed = os.path.join(home, ".augment", "bin", "auggie")
    write(managed, "#!/bin/sh\necho \"managed $*\" >> '" + log + "'\n"
          "[ \"$1 $2\" = 'token print' ] || exit 2\necho 'secret-session-token'\n[ -f '" + state + "' ] && exit 0\nexit 1\n")
    other = os.path.join(scratch, "elsewhere", "auggie")
    write(other, "#!/bin/sh\necho \"context $*\" >> '" + log + "'\nexit 0\n")
    env = dict(os.environ)
    env.update({"PATH": "/usr/bin:/bin", "HOME": home, "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"),
                "INTENTD_FILE_WATCH": "0"})
    for k in ("INTENTD_TCP_PORT", "CLAUDE_CONFIG_DIR"):
        env.pop(k, None)
    dlog = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    proc, sock = start(binary, d, env, dlog)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        row = lambda r: [x for x in r["providers"] if x["id"] == "auggie"] if isinstance(r, dict) else r
        out["signedOut"] = row(call("host.providerAuthStatus", providerId="auggie"))
        open(state, "w").close()
        out["cached"] = row(call("host.providerAuthStatus", providerId="auggie"))
        out["forced"] = row(call("host.providerAuthStatus", providerId="auggie", force=True))
        call("settings.update", changes=[{"path": "providers.paths.auggie", "value": os.path.join(scratch, "missing", "auggie")}])
        os.remove(state)
        out["badOverrideFallsThrough"] = row(call("host.providerAuthStatus", providerId="auggie", force=True))
        call("settings.update", changes=[{"path": "context.auggiePath", "value": other}])
        out["contextWins"] = row(call("host.providerAuthStatus", providerId="auggie", force=True))
        os.remove(other)
        os.remove(managed)
        call("settings.update", changes=[{"path": "context.auggiePath", "value": ""}])
        out["missing"] = row(call("host.providerAuthStatus", providerId="auggie", force=True))
        out["calls"] = [line.strip() for line in open(log)]
        out["tokenNeverShown"] = "secret-session-token" not in json.dumps(out)
    finally:
        stop(binary, d, proc)
    print(json.dumps(out))


if __name__ == "__main__":
    main()
