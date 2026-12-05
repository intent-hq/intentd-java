#!/usr/bin/env python3
"""Provider sign-in checks under named profiles and Default overrides (intentd provider_auth.rs profile_auth_status,
provider_profiles.rs provider_profiles_auth_status_impl / provider_default_auth_status_impl /
provider_profiles_test_prompt_impl, host.rs) on a second daemon of the binary under test whose PATH holds a fake
`codex` CLI: `login status` succeeds only when the probe environment sets CODEX_PROBE_SIGNED=yes. A profile that sets
it is signed in while the bare base is not; an API key profile signs in at launch (true without a probe); a Default
with saved overrides reports its own verdict on the base row; includeProfiles adds a row per saved profile; a verdict
is cached per reference and settings fingerprint, so an edited profile is probed again; a missing profile is
replacement-required for both the status and the test prompt. Never runs a real provider CLI or npx.
Args: binary, scratch dir."""
import json
import os
import shutil
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402


def res(r):
    if "error" in r:
        e = r["error"]
        return [e["code"], e["message"], (e.get("data") or {}).get("code")]
    return r["result"]


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    d = os.path.join(scratch, "d")
    home = os.path.join(d, "home")
    os.makedirs(home, exist_ok=True)
    bindir = os.path.join(scratch, "bin")
    os.makedirs(bindir)
    log = os.path.join(scratch, "codex.log")
    files = {
        "codex": "#!/bin/sh\necho \"$* signed=$CODEX_PROBE_SIGNED\" >> '" + log + "'\n"
                 "[ \"$1\" = --version ] && { echo codex-cli 0.200.0; exit 0; }\n"
                 "[ \"$1 $2\" = 'login status' ] && [ \"$CODEX_PROBE_SIGNED\" = yes ] && { echo 'Logged in'; exit 0; }\n"
                 "echo 'Not logged in' >&2; exit 1\n",
        "node": "#!/bin/sh\nexec '" + shutil.which("node") + "' \"$@\"\n",
    }
    for name, body in files.items():
        path = os.path.join(bindir, name)
        with open(path, "w") as fh:
            fh.write(body)
        os.chmod(path, 0o755)
    env = dict(os.environ)
    env.update({"PATH": bindir + os.pathsep + "/usr/bin:/bin", "HOME": home,
                "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"), "INTENTD_FILE_WATCH": "0"})
    for k in ("INTENTD_TCP_PORT", "CLAUDE_CONFIG_DIR", "CODEX_PROBE_SIGNED", "CODEX_HOME", "CODEX_API_KEY",
              "OPENAI_API_KEY"):
        env.pop(k, None)
    dlog = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    proc, sock = start(binary, d, env, dlog)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))

        def codex_rows(r):
            if not isinstance(r, dict):
                return r
            return [[row["id"].split("@")[0] + ("@" + names.get(row["id"], "?") if "@" in row["id"] else ""),
                     row["authenticated"]] for row in r["providers"] if row["id"].startswith("codex")]

        names = {}
        work = call("providers.profiles.create", baseProviderId="codex", name="Work",
                    env=[{"key": "CODEX_PROBE_SIGNED", "kind": "set", "value": "yes"}])["profile"]["id"]
        key = call("providers.profiles.create", baseProviderId="codex", name="Key",
                   env=[{"key": "CODEX_API_KEY", "kind": "set", "value": "sk-fake-profile"}])["profile"]["id"]
        names["codex@" + work] = "Work"
        names["codex@" + key] = "Key"
        out["bare"] = codex_rows(call("host.providerAuthStatus", providerId="codex"))
        out["work"] = codex_rows(call("host.providerAuthStatus", providerId="codex@" + work))
        out["key"] = codex_rows(call("host.providerAuthStatus", providerId="codex@" + key))
        out["sweep"] = codex_rows(call("host.providerAuthStatus", includeProfiles=True))
        out["sweepIgnoredForOne"] = codex_rows(call("host.providerAuthStatus", providerId="codex", includeProfiles=True))
        # A changed profile has a new fingerprint: its cached verdict no longer applies.
        call("providers.profiles.update", profileId=work, env=[{"key": "CODEX_PROBE_SIGNED", "kind": "set", "value": "no"}])
        out["edited"] = codex_rows(call("host.providerAuthStatus", providerId="codex@" + work))
        call("providers.profiles.updateDefault", baseProviderId="codex",
             env=[{"key": "CODEX_PROBE_SIGNED", "kind": "set", "value": "yes"}])
        out["defaultOverride"] = codex_rows(call("host.providerAuthStatus", providerId="codex"))
        out["missing"] = call("host.providerAuthStatus", providerId="codex@pgone")
        out["testPromptMissing"] = call("host.providerTestPrompt", providerId="codex@pgone")
        out["testPromptUnsupported"] = call("host.providerTestPrompt", providerId="dsh@" + "x")
        probes = [line.strip() for line in open(log) if line.startswith("login status")]
        out["probes"] = probes
    finally:
        stop(binary, d, proc)
    print(json.dumps(out))


if __name__ == "__main__":
    main()
