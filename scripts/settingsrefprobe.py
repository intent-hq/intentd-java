#!/usr/bin/env python3
"""settings.update provider-profile references (PROTOCOL §5.54; intentd provider_profiles.rs
validate_settings_references / settings_update_checking_profiles) on a second daemon of the binary under test: a
qualified model.defaultProvider, or a qualified model.providerDefaults / providers.fastMode key, that names no saved
profile is refused with -32602 provider-profile-not-found before anything is written; a saved profile's reference
and bare provider ids pass. Deleting a profile that a user specialist selects (coding agent, model option) is refused
with provider-profile-in-use naming each use; once free, the delete prunes its settings keys. No provider runs. Args: binary, scratch dir."""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    env = dict(os.environ)
    env.update({"PATH": "/usr/bin:/bin", "HOME": os.path.join(d, "home"), "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"),
                "INTENTD_FILE_WATCH": "0"})
    for k in ("INTENTD_TCP_PORT", "CLAUDE_CONFIG_DIR"):
        env.pop(k, None)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    ids = {}
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))

        def update(path, value):
            r = Conn(sock).call("settings.update", {"changes": [{"path": path, "value": value}]})
            if "error" in r:
                return [r["error"]["code"], r["error"]["message"], r["error"].get("data")]
            return "ok"

        def current(path):
            return call("settings.get", path=path).get("value")

        profile = call("providers.profiles.create", baseProviderId="claude-code", name="Work", env=[])["profile"]
        ref = ids["REF"] = "claude-code@" + profile["id"]
        out["missingDefault"] = update("model.defaultProvider", " claude-code@nope ")
        out["missingDefaults"] = update("model.providerDefaults", {"claude-code@nope": "mock-model"})
        out["missingFastMode"] = update("providers.fastMode", {"codex@gone": True})
        out["unchangedAfterRefusal"] = [current("model.providerDefaults"), current("providers.fastMode")]
        out["savedProfile"] = [update("model.providerDefaults", {ref: "mock-model", "codex": "gpt-x"}), update("providers.fastMode", {ref: True})]
        out["stored"] = [current("model.providerDefaults"), current("providers.fastMode")]
        call("specialist.create", id="probe-pinned", spec={"name": "Pinned", "codingAgent": ref,
                                                         "modelOptions": [{"provider": "codex", "model": "m"}, {"provider": ref, "model": "m"}]})
        r = Conn(sock).call("providers.profiles.delete", {"profileId": profile["id"]})
        err = r.get("error") or {}
        out["deleteInUse"] = [err.get("code"), err.get("message"), err.get("data")]
        out["specialistDeleted"] = "error" not in Conn(sock).call("specialist.delete", {"id": "probe-pinned", "scope": "user"})
        r = Conn(sock).call("providers.profiles.delete", {"profileId": profile["id"]})
        out["deleteFree"] = [r.get("error", {}).get("message", "ok"), current("model.providerDefaults"), current("providers.fastMode")]
    finally:
        stop(binary, d, proc)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()
