#!/usr/bin/env python3
"""host.providerAuthStatus (provider_auth.rs). Param errors on the e2e daemon (they fail before
any probe). Then a second daemon whose PATH holds only fake provider CLIs and /usr/bin:/bin:
claude's `auth status` JSON (loggedIn plus identity), codex `login status` by exit code,
cursor-agent `models` with the auth-required error, opencode `models` rows; uninstalled
providers are not probed (null); a verdict is cached until `force`. Never runs a real provider
CLI or npx. host.providerTestPrompt: param errors and an unsupported provider. host.prepareProviderAdapters:
param errors and acceptance (only ineligible ids, so nothing is downloaded). Args: sock, daemon binary, scratch dir."""
import json
import os
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def res(r):
    return [r["error"]["code"], r["error"]["message"]] if "error" in r else r["result"]


def slow(conn, method, **params):
    """A call whose reply may take longer than Conn.call's 5 s."""
    rid = conn.send(method, params)
    end = time.time() + 120
    while time.time() < end:
        frame = conn.recv(5)
        if frame is not None and frame.get("id") == rid:
            return res(frame)
    return "no reply"


def write(path, body):
    with open(path, "w") as fh:
        fh.write(body)
    os.chmod(path, 0o755)


def main():
    sock, binary, scratch = sys.argv[1:4]
    out = {}
    c = Conn(sock)
    call = lambda m, **p: res(c.call(m, p))
    out["errors"] = [call("host.providerAuthStatus", providerId=""), call("host.providerAuthStatus", providerId=5),
                     call("host.providerAuthStatus", providerId="codex", force="yes"),
                     call("host.providerAuthStatus", providerId="codex", includeProfiles=1),
                     call("host.providerAuthStatus", providerId="nope"),
                     call("host.providerAuthStatus", providerId="codex@work")]
    out["testPrompt"] = [call("host.providerTestPrompt"), call("host.providerTestPrompt", providerId="mock", model=5),
                         call("host.providerTestPrompt", providerId="nope"),
                         call("host.providerTestPrompt", providerId="unsloth")]
    out["prepare"] = [call("host.prepareProviderAdapters"), call("host.prepareProviderAdapters", providerIds="codex"),
                      call("host.prepareProviderAdapters", providerIds=[""]),
                      call("host.prepareProviderAdapters", providerIds=["mock"], extra=1),
                      call("host.prepareProviderAdapters", providerIds=["x" * 65]),
                      call("host.prepareProviderAdapters", providerIds=[]),
                      call("host.prepareProviderAdapters", providerIds=["mock", "nope"])]
    os.makedirs(scratch, exist_ok=True)
    d2 = os.path.join(scratch, "d2")
    os.makedirs(os.path.join(d2, "home"), exist_ok=True)
    fake = os.path.join(scratch, "bin")
    os.makedirs(fake, exist_ok=True)
    state = os.path.join(scratch, "claude-state.json")
    with open(state, "w") as fh:
        json.dump({"loggedIn": True, "email": " dev@example.com ", "orgName": "Acme", "subscriptionType": ""}, fh)
    write(os.path.join(fake, "claude"), "#!/bin/sh\nif [ \"$1 $2\" = 'auth status' ]; then cat '" + state + "'; exit 0; fi\n"
          "[ \"$1\" = --version ] && echo 2.1.309 && exit 0\nexit 2\n")
    write(os.path.join(fake, "codex"), "#!/bin/sh\n[ \"$1 $2\" = 'login status' ] && exit 1\nexit 0\n")
    write(os.path.join(fake, "cursor-agent"), "#!/bin/sh\necho 'Error: Authentication required. Run cursor-agent login.' >&2\nexit 1\n")
    write(os.path.join(fake, "opencode"), "#!/bin/sh\n[ \"$1\" = models ] && printf 'anthropic/claude-sonnet\\nopenai/gpt-5\\n' && exit 0\nexit 1\n")
    env = {"PATH": fake + ":/usr/bin:/bin", "HOME": os.path.join(d2, "home"),
           "INTENTD_WORKSPACES_DIR": os.path.join(d2, "workspaces"), "GIT_CONFIG_GLOBAL": "/dev/null",
           "GIT_CONFIG_NOSYSTEM": "1", "LANG": "C.UTF-8"}
    log = open(os.path.join(scratch, "d2.log"), "w")
    proc = subprocess.Popen([binary, "--data-dir", d2, "serve"], env=env, stdout=log, stderr=subprocess.STDOUT)
    sock2 = os.path.join(d2, "intentd.sock")
    for _ in range(200):
        if os.path.exists(sock2):
            break
        time.sleep(0.05)
    try:
        c2 = Conn(sock2)
        call2 = lambda m, **p: res(c2.call(m, p))
        out["all"] = call2("host.providerAuthStatus")
        with open(state, "w") as fh:
            json.dump({"loggedIn": False}, fh)
        out["cached"] = call2("host.providerAuthStatus", providerId="claude-code")
        out["forced"] = call2("host.providerAuthStatus", providerId="claude-code", force=True)
    finally:
        subprocess.run([binary, "--data-dir", d2, "stop"], capture_output=True, env=env)
        try:
            proc.wait(10)
        except subprocess.TimeoutExpired:
            proc.kill()
    print(json.dumps(out))


if __name__ == "__main__":
    main()
