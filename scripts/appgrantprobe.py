#!/usr/bin/env python3
"""Intent apps, privileged step 1: a level 3 manifest with scopes (defaults filled, risk tier and
critical flags), app.approve grant rules (subsets, fs roots canonical, picked folders, blocked data
dir, execution policy, riskAcknowledged, dry run risk of the grant, an unchanged re-approval),
previewGrant on an install dry run, the session's grantedScopes / executionPolicy, hostBlockedPaths
checks and the secrets entries of App. Args: sock, scratch dir."""
import json
import os
import shutil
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
    # Outside the data dir, which is blocked for apps.
    root = tempfile.mkdtemp(prefix="appgrant-")
    real = os.path.realpath(root)
    for d in ["docs", "work", "pick1", "pick2"]:
        os.makedirs(os.path.join(root, d), exist_ok=True)
    perms = {"level": 3, "features": ["exec", "fsRead", "fsWrite", "network", "openExternal", "secrets"],
             "scopes": {"network": {"origins": ["https://api.example.com", "https://*.example.org"], "allowPrivateNet": True},
                        "exec": {"commands": ["git", "ls"], "allowShell": True, "cwdMode": "approved-dirs"},
                        "fs": {"read": [root + "/docs", "$USER_PICK", "~/.ssh"], "write": [root + "/work", "~/"]},
                        "secrets": {"names": ["API_KEY", "TOKEN"], "bindings": {"API_KEY": {"origins": ["https://api.example.com"], "commands": ["$SHELL"]}}}}}
    bundle(root, "app", manifest(id="grant-app", permissions=perms))
    bundle(root, "plain", manifest(id="plain-app", permissions={"level": 3, "features": ["fsRead"], "scopes": {"fs": {"read": ["$USER_PICK"]}}}))
    ws = call("workspace.create", title="Grants", repositoryPath=root, skipWorktree=True)["workspace"]["id"]
    out = {}
    app = call("app.install", workspaceId=ws, path="app")["app"]
    h = app["bundleHash"]
    out["requested"] = [app["permissions"], app["risk"], app["secrets"]]
    good = {"network": {"origins": ["https://api.example.com"], "methods": ["GET"]},
            "exec": {"commands": ["git"], "allowShell": True, "cwdMode": "temp"},
            "fs": {"read": [root + "/docs", root + "/pick1", root + "/pick2"], "write": [root + "/work"]},
            "secrets": {"names": ["API_KEY"]}}
    feats = ["exec", "fsRead", "fsWrite", "network", "secrets"]
    ap = lambda **kw: call("app.approve", appId="grant-app", bundleHash=h, level=3, **kw)
    bad = lambda **change: ap(features=feats, grantedScopes={**good, **change})
    out["grantErrors"] = [
        ap(features=feats),
        ap(features=["exec"], grantedScopes={"exec": good["exec"], "network": good["network"]}),
        bad(network={"origins": ["https://other.example.com"], "methods": ["GET"]}),
        bad(network={"origins": [], "methods": ["GET"]}),
        bad(network={"origins": ["https://api.example.com"]}),
        bad(exec={"commands": ["git"], "cwdMode": "any"}),
        bad(exec={"commands": ["git"], "allowShell": "yes"}),
        bad(fs={"read": [root + "/docs"], "write": [root + "/work", root + "/docs"]}),
        bad(fs={"read": [root + "/missing"], "write": [root + "/work"]}),
        bad(fs={"read": ["relative"], "write": [root + "/work"]}),
        bad(secrets={"names": ["API_KEY"], "bindings": {"API_KEY": {"origins": [], "commands": []}}}),
        bad(secrets={"names": ["OTHER"]}),
        bad(bogus={}),
        ap(features=feats, grantedScopes=good, executionPolicy={"exec": "sometimes"}),
        ap(features=["fsRead"], grantedScopes={"fs": {"read": []}}, executionPolicy={"exec": "auto"}),
    ]
    out["notAcknowledged"] = ap(features=feats, grantedScopes=good)
    dry = ap(features=feats, grantedScopes=good, dryRun=True)
    out["dryRun"] = [dry["dryRun"], dry["risk"], dry["app"]["approval"]["grantedScopes"], dry["app"]["approval"]["executionPolicy"],
                     dry["app"]["risk"], call("app.get", appId="grant-app")["app"]["approval"]["status"]]
    approved = ap(features=feats, grantedScopes=good, riskAcknowledged=True)["app"]
    out["approved"] = [approved["approval"]["status"], approved["approval"]["grantedScopes"], approved["approval"]["executionPolicy"], approved["secrets"]]
    again = ap(features=feats, grantedScopes=good, riskAcknowledged=True)["app"]
    out["unchanged"] = again["approval"]["approvedAt"] == approved["approval"]["approvedAt"]
    sess = call("app.session.open", appId="grant-app")
    out["session"] = [sess["grantedScopes"] == approved["approval"]["grantedScopes"], sess["executionPolicy"], sess["level"], sess["features"]]
    out["hostBlocked"] = [call("app.session.open", appId="grant-app", hostBlockedPaths="x"),
                          call("app.session.open", appId="grant-app", hostBlockedPaths=["relative"]),
                          call("app.session.open", appId="grant-app", hostBlockedPaths=["/a"] * 9),
                          sorted(call("app.session.open", appId="grant-app", hostBlockedPaths=["/a", "C:\\\\b"]))]
    narrowed = ap(features=["fsRead"], grantedScopes={"fs": {"read": [root + "/docs"]}})["app"]
    out["narrowed"] = [narrowed["approval"]["features"], narrowed["approval"]["grantedScopes"], narrowed["approval"]["executionPolicy"], narrowed["open"]]
    out["policies"] = [ap(features=["exec"], grantedScopes={"exec": {"commands": ["git"]}}, dryRun=True)["app"]["approval"]["executionPolicy"],
                       ap(features=["exec"], grantedScopes={"exec": {"commands": ["git"]}}, executionPolicy={"exec": "prompt-each-time"}, dryRun=True)["app"]["approval"]["executionPolicy"]]
    prev = call("app.install", workspaceId=ws, path="plain", dryRun=True, previewGrant={"level": 3, "features": ["fsRead"], "grantedScopes": {"fs": {"read": [root + "/pick1"]}}})
    out["preview"] = [prev["dryRun"], prev["risk"], prev["app"]["approval"]["grantedScopes"], prev["app"]["risk"]]
    out["previewErrors"] = [call("app.install", workspaceId=ws, path="plain", dryRun=True, previewGrant={"level": 3, "features": ["fsRead"], "grantedScopes": {"fs": {"read": []}}})["app"]["approval"]["grantedScopes"],
                            call("app.install", workspaceId=ws, path="plain", dryRun=True, previewGrant={"level": 3, "features": ["fsRead"], "grantedScopes": {"fs": {"read": ["/" + "x" * 10]}}})]
    call("app.uninstall", appId="grant-app")
    shutil.rmtree(root, ignore_errors=True)
    print(json.dumps(out).replace(real, "<S>").replace(root, "<S>").replace(ws, "WS"))


if __name__ == "__main__":
    main()
