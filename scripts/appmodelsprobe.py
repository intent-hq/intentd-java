#!/usr/bin/env python3
"""Intent apps, phase 1b: app.models.list and app.complete from an app connection (the models
feature gate, the provider rows, the param checks, explicit routing refusals and the unavailable
answers: no default provider, a disabled provider, the auggie print route). No call runs a real
provider. Args: sock, scratch dir."""
import json
import os
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from applibprobe import bundle, manifest  # noqa: E402


def main():
    c = Conn(sys.argv[1])
    res = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    os.makedirs(sys.argv[2], exist_ok=True)
    root = tempfile.mkdtemp(dir=sys.argv[2])
    perms = {"level": 2, "features": ["models", "notifications"]}
    bundle(root, "app", manifest(id="models-app", permissions=perms))
    ws = call("workspace.create", title="App models", repositoryPath=root, skipWorktree=True)["workspace"]["id"]
    h = call("app.install", workspaceId=ws, path="app")["app"]["bundleHash"]
    out = {}

    def session(features):
        call("app.approve", appId="models-app", bundleHash=h, level=2, features=features)
        tok = call("app.session.open", appId="models-app")["token"]
        a = Conn(sys.argv[1])
        acall = lambda m, **p: res(a.call(m, p))
        acall("app.session.attach", token=tok)
        return acall

    plain = session(["notifications"])
    out["gate"] = [plain("app.models.list"), plain("app.complete", prompt="hi")]
    call("app.revoke", appId="models-app")
    acall = session(["models"])
    listed = acall("app.models.list")
    rows = listed["providers"]
    out["rows"] = [[r["providerId"], r["displayName"], sorted(r), type(r["available"]).__name__,
                    (r["reason"] is None) == r["available"], isinstance(r["models"], list), r["webTools"]]
                   for r in rows if "@" not in r["providerId"]]
    out["auggie"] = [r for r in rows if r["providerId"] == "auggie"][0]["reason"]
    out["defaultUnset"] = listed["defaultProvider"]
    out["params"] = [acall("app.complete"), acall("app.complete", prompt=""), acall("app.complete", prompt=5),
                     acall("app.complete", prompt="x" * 200001), acall("app.complete", prompt="hi", system="s" * 50001),
                     acall("app.complete", prompt="hi", timeoutMs=999), acall("app.complete", prompt="hi", timeoutMs=300001),
                     acall("app.complete", prompt="hi", tools="web"), acall("app.complete", prompt="hi", tools=["web", "shell"]),
                     acall("app.complete", prompt="hi", tools=[1]), acall("app.complete", prompt="hi", provider=3)]
    out["noDefault"] = acall("app.complete", prompt="hi")
    out["routing"] = [acall("app.complete", prompt="hi", provider="mock"), acall("app.complete", prompt="hi", provider="pi", model="no-such-model"),
                      acall("app.complete", prompt="hi", provider="auggie", tools=["web"])]
    call("settings.update", changes=[{"path": "providers.enabled", "value": {"pi": False}},
                                     {"path": "model.defaultProvider", "value": "pi"}])
    pi = [r for r in acall("app.models.list")["providers"] if r["providerId"] == "pi"][0]
    out["disabled"] = [acall("app.models.list")["defaultProvider"], pi["available"], pi["reason"], acall("app.complete", prompt="hi")]
    call("settings.reset", path="providers.enabled")
    call("settings.reset", path="model.defaultProvider")
    out["notApp"] = [call("app.models.list"), call("app.complete", prompt="hi")]
    call("app.uninstall", appId="models-app")
    print(json.dumps(out).replace(ws, "WS"))


if __name__ == "__main__":
    main()
