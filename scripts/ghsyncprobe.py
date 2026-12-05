#!/usr/bin/env python3
"""The gh CLI side of a GitHub revoke (intent-sourcecontrol gh_sync.rs logout_gh_after_revoke) on a second daemon of the
binary under test with a fake `gh` on PATH: github.revoke logs gh out of github.com (for its active account) only
when gh's active token is exactly the revoked one; a gh login with another token is left alone. The token is never on
gh's argv. (The sync after a device flow runs only against the production login host, so no probe starts it.)
Args: binary, scratch dir."""
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402

TOKEN = "ghp_fakeRevokedToken0000000000000000000"


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    bindir = os.path.join(scratch, "bin")
    os.makedirs(bindir)
    log = os.path.join(scratch, "gh.log")
    held = os.path.join(scratch, "gh-token")
    with open(os.path.join(bindir, "gh"), "w") as f:
        f.write("#!/bin/sh\necho \"$*\" >> '" + log + "'\n"
                "case \"$1 $2\" in\n"
                "  'auth status') printf 'github.com\\n  \\xe2\\x9c\\x93 Logged in to github.com account alice (keyring)\\n  - Active account: true\\n'; exit 0;;\n"
                "  'auth token') cat '" + held + "'; exit 0;;\n"
                "  'auth logout') exit 0;;\n"
                "esac\nexit 1\n")
    os.chmod(os.path.join(bindir, "gh"), 0o755)
    env = dict(os.environ)
    env.update({"PATH": bindir + ":/usr/bin:/bin", "HOME": os.path.join(d, "home"), "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"),
                "INTENTD_FILE_WATCH": "0", "INTENTD_GITHUB_API_BASE_URI": "http://127.0.0.1:9", "INTENTD_GITHUB_LOGIN_BASE_URI": "http://127.0.0.1:9"})
    for k in ("INTENTD_TCP_PORT", "GITHUB_TOKEN", "GH_TOKEN", "INTENTD_DISABLE_GH_CLI"):
        env.pop(k, None)
    dlog = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    proc, sock = start(binary, d, env, dlog)

    def calls():
        return [line.strip() for line in open(log)] if os.path.exists(log) else []

    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        for name, gh_token in (("other", "ghp_someoneElse"), ("same", TOKEN)):
            with open(held, "w") as f:
                f.write(gh_token + "\n")
            if os.path.exists(log):
                os.remove(log)
            call("settings.update", changes=[{"path": "sourceControl.github.token", "value": TOKEN}])
            out[name] = [call("github.revoke")]
            time.sleep(1.5)
            out[name].append([c for c in calls() if c.startswith("auth ")])
        out["tokenNeverOnArgv"] = TOKEN not in json.dumps(out)
    finally:
        stop(binary, d, proc)
    print(json.dumps(out))


if __name__ == "__main__":
    main()
