#!/usr/bin/env python3
"""The daemon-backed git credential helper (monorepo#884): system.gitCredential answers only
https://github.com while sourceControl.github.exposeGitCredentialToChildren is on; the
`git-credential` CLI mode answers git's `get` through it and stays silent otherwise; a saved
script's git sees the helper ahead of every other github.com helper (GIT_CONFIG_PARAMETERS) and
`git credential fill` gets the stored token through it; with the setting off nothing is
injected. Args: sock, daemon binary, data dir, scratch dir."""
import json
import os
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402

TOKEN = "ghp_gitcred_probe"


def main():
    sock, binary, data, scratch = sys.argv[1:5]
    os.makedirs(scratch, exist_ok=True)
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], check=True)
    subprocess.run(["git", "-C", repo, "config", "user.name", "Probe"], check=True)
    subprocess.run(["git", "-C", repo, "config", "user.email", "probe@x"], check=True)
    subprocess.run(["git", "-C", repo, "commit", "-q", "--allow-empty", "-m", "root"], check=True)
    c = Conn(sock)
    res = lambda r: [r["error"]["code"], r["error"]["message"]] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    call("settings.update", changes=[{"path": "sourceControl.github.token", "value": TOKEN}])
    out = {}
    cred = lambda **p: call("system.gitCredential", **p)
    out["rpc"] = [cred(protocol="https", host="github.com", pid=1), cred(protocol="HTTPS", host="GitHub.com"),
                  cred(protocol="http", host="github.com"), cred(protocol="https", host="gitlab.com", path="g/r.git"),
                  cred()]

    def helper(op, text):
        r = subprocess.run([binary, "--data-dir", data, "git-credential", op], input=text.encode(),
                           capture_output=True, timeout=30)
        return [r.returncode, r.stdout.decode()]

    out["cli"] = [helper("get", "protocol=https\nhost=github.com\n\n"),
                  helper("get", "protocol=https\nhost=github.com\nusername=alice\n\n"),
                  helper("store", "protocol=https\nhost=github.com\nusername=x-access-token\npassword=p\n\n"),
                  helper("get", "protocol=https\nhost=example.com\n\n"),
                  helper("get", "protocol=https\nhost=gitlab.com\npath=g/r.git\n\n")]
    ws = c.call("workspace.create", {"repositoryPath": repo, "branch": "gitcred", "skipBaseRefresh": True})["result"]["workspace"]["id"]
    command = ('case "$GIT_CONFIG_PARAMETERS" in *" --data-dir "*git-credential*) echo injected;; *) echo none;; esac; '
               "printf 'protocol=https\\nhost=github.com\\n\\n' | GIT_TERMINAL_PROMPT=0 git credential fill")
    call("script.create", workspaceId=ws, name="cred", command=command, mode="command", scriptId="gitcred-1", purpose="saved")
    run = call("script.run", workspaceId=ws, scriptId="gitcred-1")
    out["script"] = run.get("output", run) if isinstance(run, dict) else run
    call("settings.update", changes=[{"path": "sourceControl.github.exposeGitCredentialToChildren", "value": False}])
    out["off"] = [cred(protocol="https", host="github.com"), helper("get", "protocol=https\nhost=github.com\n\n")]
    call("script.create", workspaceId=ws, name="env",
         command='case "$GIT_CONFIG_PARAMETERS" in *" --data-dir "*git-credential*) echo injected;; *) echo none;; esac',
         mode="command",
         scriptId="gitcred-2", purpose="saved")
    run = call("script.run", workspaceId=ws, scriptId="gitcred-2")
    out["offScript"] = run.get("output", run) if isinstance(run, dict) else run
    call("settings.reset", path="sourceControl.github.exposeGitCredentialToChildren")
    call("settings.reset", path="sourceControl.github.token")
    print(json.dumps(out))


if __name__ == "__main__":
    main()
