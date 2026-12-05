#!/usr/bin/env python3
"""ws.file.getAttachment on a remote agent (intentd executor workspace_api.rs file_get_attachment, file_ops
attachment_data / AttachmentPieces, node link file.attachmentData) between two daemons on loopback: backend B holds a
small attachment and a 9 MB one; the agent on machine A copies them into its checkout (the large one in 4 MiB pieces,
kept only when its size and sha256 match), a repeat copy is a no-op, and an unknown id and a destDir outside the
checkout are refused. Args: binary, scratch dir."""
import base64
import hashlib
import json
import os
import re
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import daemon, res  # noqa: E402
from workersrestartprobe import stop  # noqa: E402

GENV = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}


def run(*a, cwd=None):
    subprocess.run(list(a), cwd=cwd, env=GENV, check=True, capture_output=True)


def commit(repo, name):
    open(os.path.join(repo, name), "w").write(name + "\n")
    run("git", "-C", repo, "add", ".")
    run("git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", name)



CODE = r"""
const ids = JSON.parse((await ws.note.read((await ws.note.list()).find(n => n.title === 'Attach ids').id)).rawContent.trim());
const shape = (r) => [r.path, r.fileName, r.size, r.mimeType ?? null];
const tryGet = async (...args) => { try { return shape(await ws.file.getAttachment(...args)); } catch (e) { return String(e.message).replace(/[0-9a-f-]{36}/g, 'ID').slice(0, 200); } };
const out = {};
out.small = await tryGet(ids.small);
out.again = await tryGet(ids.small);
out.big = await tryGet(ids.big, 'got');
out.unknown = await tryGet('att-nope');
out.escape = await tryGet(ids.small, '../outside');
const r = await ws.host.exec({ command: 'sh', args: ['-c', 'cat .intent/attachments/notes.txt; sha256sum got/big.bin | cut -c1-64; cat got/.gitignore; ls -a got .intent/attachments | grep -c part || true'] });
out.files = r.stdout;
return 'RAT<' + JSON.stringify(out) + '>RA';
"""


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    log = open(os.path.join(scratch, "daemons.log"), "w")
    os.environ["INTENTD_MCP_BRIDGE_EXE"] = binary
    os.environ["MOCK_AGENT_BEHAVIOR"] = json.dumps({"response": "ok", "rules": [
        {"ifPromptContains": "fetch-now", "response": "fetched", "emitToolBlocks": True,
         "toolCalls": [{"name": "workspace_api", "arguments": {"summary": "fetch", "code": CODE}}]}]})
    repo = os.path.join(scratch, "repo")
    run("git", "init", "-q", "-b", "main", repo)
    commit(repo, "README.md")
    out = {}
    da, _, pa, sa = daemon(binary, scratch, "a", log)
    db, _, pb, sb = daemon(binary, scratch, "b", log)
    try:
        a = lambda m, **p: res(Conn(sa).call(m, p))
        b = lambda m, **p: res(Conn(sb).call(m, p))
        info = b("remoteMachines.backendInfo")
        mint = a("executor.mint", backendId=info["backendId"], backendName="Backend B")
        b("remoteMachines.add", machineId=mint["machine"]["daemonId"], name="Machine A", hosts=["127.0.0.1"], port=a("system.status")["port"],
          fingerprint=a("server.pairingInfo")["certFingerprint"], credentialId=mint["credentialId"], token=mint["token"])
        ws = b("workspace.create", title="Attach", repositoryPath=repo)["workspace"]["id"]
        small = b("file.placeAttachment", workspaceId=ws, fileName="notes.txt", data=base64.b64encode(b"hello remote\n").decode(), mimeType="text/plain")
        big = os.urandom(9 * 1024 * 1024 + 123)
        sha = hashlib.sha256(big).hexdigest()
        begin = b("file.attachmentUpload.begin", workspaceId=ws, fileName="big.bin", sizeBytes=len(big), sha256=sha, mimeType="application/octet-stream")
        step = int(begin.get("maxChunkBytes") or 1024 * 1024)
        for i in range(0, len(big), step):
            b("file.attachmentUpload.chunk", workspaceId=ws, uploadId=begin["uploadId"], seq=i // step, data=base64.b64encode(big[i:i + step]).decode())
        committed = b("file.attachmentUpload.commit", workspaceId=ws, uploadId=begin["uploadId"])
        ids = {"small": (small.get("attachment") or small).get("id") or small.get("attachmentId"),
               "big": (committed.get("attachment") or committed).get("id") or committed.get("attachmentId")}
        b("note.create", workspaceId=ws, title="Attach ids", content=json.dumps(ids))
        sub = Conn(sb)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)
        far = b("agent.create", workspaceId=ws, provider="mock", name="Far", placement={"target": "remote"})["agent"]["id"]
        b("agent.sendMessage", agentId=far, workspaceId=ws, content="fetch-now")
        deadline = time.time() + 120
        while time.time() < deadline:
            if any(e["event"]["data"].get("agentId") == far for e in sub.events(0.5)):
                break
        conv = b("agent.getConversation", agentId=far)["messages"]
        found = re.findall(r"RAT<(.*?)>RA", json.dumps(conv))
        got = None
        if found:
            text = found[-1]
            for _ in range(3):
                try:
                    got = json.loads(text)
                    break
                except json.JSONDecodeError:
                    text = json.loads('"' + text + '"')
        if isinstance(got, dict):
            files = got.pop("files", "").split("\n") + ["", "", "", ""]
            got["files"] = [files[0], files[1] == sha, files[2], files[3]]
        out = got if got is not None else {"missing": json.dumps(conv)[-400:]}
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
    print(json.dumps(out))


if __name__ == "__main__":
    main()
