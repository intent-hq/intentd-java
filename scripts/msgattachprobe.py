#!/usr/bin/env python3
"""Message attachments (PROTOCOL §5.5; intentd agent_ops.rs validate_image_blocks / validate_file_blocks /
user_message_blocks / resolve_image_block_refs, agent_manager.rs append_attachment_blocks) on a second daemon of the
binary under test with the mock ACP agent behind a fake npx: agent.sendMessage with an inline image, an image by
attachment reference and a file by reference stores text, image and file blocks (references stay references); the
prompt gets both images as ACP image blocks (the referenced bytes read from the attachment store) and the file as a
ws.file.getAttachment notice; a queued send keeps its attachments for the drained turn; malformed blocks are refused
before anything is stored. Args: binary, scratch dir."""
import base64
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersprobe import fake_toolchain  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402

FETCH = """const notes = await ws.note.list();
const n = notes.find((x) => x.title === 'attach-id');
const id = (await ws.note.read(n.id)).rawContent.trim();
const got = await ws.file.getAttachment(id, 'got');
const again = await ws.file.getAttachment(id, 'got');
let missing; try { await ws.file.getAttachment('nope'); } catch (e) { missing = e.message.split('\\n')[0]; }
let outside; try { await ws.file.getAttachment(id, '../outside'); } catch (e) { outside = e.message.split('\\n')[0]; }
return { got, again: again.path, missing, outside };"""
PNG = base64.b64encode(b"\x89PNG\r\n\x1a\nprobe-inline").decode()
REF_BYTES = b"\x89PNG\r\n\x1a\nprobe-referenced"


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    bindir = os.path.join(scratch, "bin")
    fake_toolchain(bindir, os.path.join(scratch, "report"))
    prompts = os.path.join(scratch, "prompts.log")
    behavior = {"response": "Seen.", "agentInfo": {"name": "@agentclientprotocol/claude-agent-acp", "version": "0.95.0"},
                "rules": [{"ifPromptContains": "SLOW", "response": "Slow.", "delayMs": 2500},
                          {"ifPromptContains": "FETCH-ATTACHMENT", "response": "Fetched.", "emitToolBlocks": True, "toolCalls": [
                              {"name": "workspace_api", "arguments": {"summary": "get", "code": FETCH}}]}]}
    env = dict(os.environ)
    env.update({"PATH": bindir + os.pathsep + "/usr/bin:/bin", "HOME": os.path.join(d, "home"),
                "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"), "MOCK_AGENT_BEHAVIOR": json.dumps(behavior),
                "MOCK_AGENT_PROMPT_LOG": prompts, "INTENTD_FILE_WATCH": "0", "INTENTD_DEQUEUE_WAIT_MIN_MS": "300",
                "INTENTD_MCP_BRIDGE_EXE": binary})
    for k in ("INTENTD_TCP_PORT", "MOCK_AGENT_SESSION_MCP", "CLAUDE_CONFIG_DIR"):
        env.pop(k, None)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    ids = {}
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
        repo = os.path.join(scratch, "repo")
        import subprocess
        subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
        with open(os.path.join(repo, "README.md"), "w") as f:
            f.write("attachments\n")
        subprocess.run(["git", "-C", repo, "add", "."], env=genv, check=True)
        subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init"], env=genv, check=True)
        ws = ids["WS"] = call("workspace.create", title="Attachments", repositoryPath=repo)["workspace"]["id"]
        agent = ids["AGENT"] = call("agent.create", workspaceId=ws, provider="claude-code", name="Viewer", model="mock-model")["agent"]["id"]
        img = call("file.placeAttachment", workspaceId=ws, fileName="shot.png", data=base64.b64encode(REF_BYTES).decode(), mimeType="image/png")
        doc = call("file.placeAttachment", workspaceId=ws, fileName="notes.txt", data=base64.b64encode(b"hello notes\n").decode(), mimeType="text/plain")
        if not isinstance(img, dict):
            raise SystemExit("place failed: " + json.dumps(img))
        ids["IMG"] = img["attachmentId"]
        ids["DOC"] = doc["attachmentId"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)
        idles = []

        def wait(n):
            deadline = time.time() + 90
            while time.time() < deadline and len(idles) < n:
                for e in sub.events(0.3):
                    if e["event"]["type"] == "agent:idle" and e["event"]["data"].get("agentId") == agent:
                        idles.append(1)

        bad = lambda **p: (lambda r: [r["error"]["code"], r["error"]["message"]] if "error" in r else "ok")(
            Conn(sock).call("agent.sendMessage", dict({"agentId": agent, "workspaceId": ws, "content": "bad"}, **p)))
        out["refused"] = [bad(fileBlocks=[{"fileName": "x.txt", "data": "eA=="}]), bad(fileBlocks=[{"fileName": "x.txt"}]),
                          bad(imageBlocks=[{"data": PNG, "mimeType": "image/png", "attachmentId": ids["IMG"]}]), bad(imageBlocks=[{"mimeType": "image/png"}])]
        images = [{"data": PNG, "mimeType": "image/png"}, {"attachmentId": ids["IMG"]}]
        files = [{"attachmentId": ids["DOC"], "fileName": "notes.txt", "mimeType": "text/plain", "size": 12}]
        call("agent.sendMessage", agentId=agent, workspaceId=ws, content="look at these", imageBlocks=images, fileBlocks=files)
        wait(1)
        call("agent.sendMessage", agentId=agent, workspaceId=ws, content="SLOW first")
        time.sleep(0.5)
        queued = call("agent.sendMessage", agentId=agent, workspaceId=ws, content="queued with an image", imageBlocks=[{"attachmentId": ids["IMG"]}])
        wait(2)
        time.sleep(1)
        conv = call("agent.getConversation", agentId=agent)["messages"]
        users = [m for m in conv if m["role"] == "user"]
        out["stored"] = [[{k: v for k, v in b.items() if k in ("type", "mimeType", "attachmentId", "fileName", "size")} | ({"data": True} if "data" in b else {})
                          for b in u["contentBlocks"]] for u in users if u["contentBlocks"] and (u["contentBlocks"][0].get("text") or "").startswith(("look at these", "queued with an image"))]
        out["queued"] = queued.get("queued")
        call("note.create", workspaceId=ws, title="attach-id", content=ids["DOC"])
        call("agent.sendMessage", agentId=agent, workspaceId=ws, content="FETCH-ATTACHMENT now")
        wait(3)
        conv = call("agent.getConversation", agentId=agent)["messages"]
        results = [b.get("output") for m in conv if m["role"] == "assistant" for b in m["contentBlocks"] if b.get("type") == "tool_result"]
        fetched = results[-1] if results else None
        text_out = fetched[0]["text"] if isinstance(fetched, list) and fetched and isinstance(fetched[0], dict) else fetched
        try:
            parsed = json.loads(text_out)
        except (TypeError, ValueError):
            parsed = text_out
        if isinstance(parsed, str):
            parsed = "\n".join(line for line in parsed.split("\n") if "uploadedAt" not in line)
        checkout = call("workspace.get", workspaceId=ws)["workspace"].get("worktreePath") or repo
        copied = os.path.join(checkout, "got", "notes.txt")
        out["getAttachment"] = [parsed, open(copied).read() if os.path.exists(copied) else None,
                                open(os.path.join(checkout, "got", ".gitignore")).read() if os.path.exists(os.path.join(checkout, "got", ".gitignore")) else None]
        conv = call("agent.getConversation", agentId=agent)["messages"]
        first_row = next(m for m in conv if m["role"] == "user" and (m["contentBlocks"][0].get("text") or "").startswith("look at these"))
        inline = next(b for b in first_row["contentBlocks"] if b.get("type") == "image" and "attachmentId" not in b)
        badref = Conn(sock).call("agent.editAndRegenerate", {"agentId": agent, "workspaceId": ws, "messageId": first_row["id"], "content": "x",
                                                            "imageBlocks": [{"messageId": first_row["id"]}]})
        call("agent.editAndRegenerate", agentId=agent, workspaceId=ws, messageId=first_row["id"], content="look again",
             imageBlocks=[{"messageId": first_row["id"], "blockId": inline["id"]}])
        wait(4)
        conv = call("agent.getConversation", agentId=agent)["messages"]
        edited = [m for m in conv if m["role"] == "user"]
        out["edit"] = [(badref.get("error") or {}).get("message"), len(edited), [b.get("type") for b in edited[0]["contentBlocks"]] if edited else None]
    finally:
        stop(binary, d, proc)
    logged = [json.loads(line) for line in open(prompts)]
    first = next((p for p in logged if "look at these" in (p.get("text") or "")), {})
    later = next((p for p in logged if "queued with an image" in (p.get("text") or "")), {})
    blocks = first.get("blocks") or []
    datas = [b.get("data") for b in blocks if b.get("type") == "image"]
    notice = [b.get("text") for b in blocks if b.get("type") == "text" and "[Attachment:" in (b.get("text") or "")]
    out["prompt"] = [first.get("blockTypes"), datas == [PNG, base64.b64encode(REF_BYTES).decode()], [b.get("mimeType") for b in blocks if b.get("type") == "image"], notice]
    regen = next((p for p in logged if "look again" in (p.get("text") or "")), {})
    out["editPrompt"] = [regen.get("blockTypes"), [b.get("data") for b in (regen.get("blocks") or []) if b.get("type") == "image"] == [PNG]]
    out["queuedPrompt"] = [later.get("blockTypes"), [b.get("data") for b in (later.get("blocks") or []) if b.get("type") == "image"] == [base64.b64encode(REF_BYTES).decode()]]
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()
