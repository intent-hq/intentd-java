#!/usr/bin/env python3
"""voice.transcribe and voice.getWorkspaceVocabulary against a loopback provider stub on the e2e
GitHub port (INTENTD_TEST_VOICE_API_URL, a Java-only seam): param errors; no key is
voice-no-api-key; ElevenLabs gets the Scribe v2 form with the sanitized keyterms (voice.vocabulary,
the workspace's derived terms, then the request's); OpenAI gets the composed prompt and falls back
to whisper-1 when the model is unavailable; a rejected key is an internal error; the workspace
vocabulary comes from the spec and README files. Args: sock, stub port."""
import base64
import email
import email.policy
import json
import os
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402

LOG = []
PLAN = {"openai404": set(), "status": None}


def fields(handler):
    n = int(handler.headers.get("Content-Length", "0"))
    raw = handler.rfile.read(n)
    msg = email.message_from_bytes(b"Content-Type: " + handler.headers["Content-Type"].encode() + b"\r\n\r\n" + raw,
                                   policy=email.policy.HTTP)
    out = []
    for part in msg.iter_parts():
        name = part.get_param("name", header="content-disposition")
        filename = part.get_filename()
        data = part.get_payload(decode=True)
        if filename:
            out.append([name, filename, part.get_content_type(), base64.b64encode(data).decode()])
        else:
            out.append([name, data.decode()])
    return out


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        auth = self.headers.get("xi-api-key") or self.headers.get("Authorization")
        f = fields(self)
        LOG.append([self.path, auth, f])
        if PLAN["status"]:
            return self.reply(PLAN["status"], {"detail": "invalid api key"})
        if self.path == "/voice/v1/speech-to-text":
            return self.reply(200, {"text": "hello from scribe", "words": [{"text": "hello", "end": 0.5},
                                                                          {"text": "scribe", "end": 1.25}]})
        if self.path == "/voice/v1/audio/transcriptions":
            model = dict((x[0], x[1]) for x in f if len(x) == 2).get("model")
            if model in PLAN["openai404"]:
                return self.reply(404, {"error": {"message": f"model {model} not found"}})
            return self.reply(200, {"text": "hello from " + model, "duration": 2.5})
        return self.reply(404, {"detail": "not found"})


def main():
    srv = ThreadingHTTPServer(("127.0.0.1", int(sys.argv[2])), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    c = Conn(sys.argv[1])
    res = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    tr = lambda **p: call("voice.transcribe", **p)
    audio = base64.b64encode(b"RIFF-fake-audio").decode()

    def log():
        out = list(LOG)
        LOG.clear()
        return out

    out = {}
    out["errors"] = [
        tr(), tr(audio=5), tr(audio="  "), tr(audio="!!!!"), tr(audio="QQ"), tr(audio="===="),
        tr(audio=audio, provider="whisper"), tr(audio=audio, workspaceId=7),
        tr(audio=audio, context={"keyterms": "a"}), tr(audio=audio, context={"keyterms": ["a", 1]}),
        call("voice.getWorkspaceVocabulary"), call("voice.getWorkspaceVocabulary", workspaceId="no-such-ws"),
    ]
    out["noKey"] = [tr(audio=audio), tr(audio=audio, provider="openai"), log()]
    # A workspace whose spec and README carry project vocabulary.
    ws = c.call("workspace.create", {"title": "Voice"})["result"]["workspace"]
    wid = ws["id"]
    call("note.update", workspaceId=wid, noteId="spec", content="# Frobnicator\n\nThe `quuxWidget` talks to intentd over JSON-RPC.\nUse frobnicator and quuxWidget daily.\n")
    root = ws.get("worktreePath")
    if root:
        os.makedirs(root, exist_ok=True)
        with open(os.path.join(root, "README.md"), "w") as fh:
            fh.write("## Xyzzy\n\nxyzzy_core and Frobnicator ship together.\n")
    vocab = call("voice.getWorkspaceVocabulary", workspaceId=wid)
    out["vocabulary"] = [vocab, bool(root)]
    call("settings.update", changes=[{"path": "voice.workspaceVocabulary.maxTerms", "value": 2}])
    out["maxTerms"] = call("voice.getWorkspaceVocabulary", workspaceId=wid)
    call("settings.update", changes=[{"path": "voice.workspaceVocabulary.maxTerms", "value": 0}])
    out["maxTermsZero"] = call("voice.getWorkspaceVocabulary", workspaceId=wid)
    call("settings.reset", path="voice.workspaceVocabulary.maxTerms")
    # ElevenLabs with the stored key: user vocabulary, workspace terms, then request keyterms.
    call("settings.update", changes=[{"path": "voice.elevenlabs.apiKey", "value": "el-key"},
                                     {"path": "voice.openai.apiKey", "value": "oa-key"},
                                     {"path": "voice.vocabulary", "value": ["Intent", "a<b>c", "two words"]}])
    out["elevenlabs"] = [tr(audio=audio, mimeType="audio/wav", language=" de ", workspaceId=wid,
                            context={"keyterms": ["intent", "{brace}", "one two three four five six"], "prompt": "p"}),
                         log()]
    out["elevenlabsDefaults"] = [tr(audio=audio), log()]
    # OpenAI: the prompt carries the merged terms; an unavailable model falls back to whisper-1.
    call("settings.update", changes=[{"path": "voice.provider", "value": "openai"},
                                     {"path": "voice.language", "value": "fr"}])
    PLAN["openai404"] = {"gpt-4o-transcribe"}
    out["openai"] = [tr(audio=audio, mimeType="audio/ogg; codecs=opus", context={"prompt": "  Names: Ada  "}), log()]
    call("settings.update", changes=[{"path": "voice.openai.model", "value": "whisper-1"}])
    PLAN["openai404"] = {"whisper-1"}
    out["openaiNoFallback"] = [tr(audio=audio), [x[2][1] for x in log()]]
    PLAN["openai404"] = set()
    PLAN["status"] = 401
    out["rejected"] = [tr(audio=audio, provider="elevenlabs"), tr(audio=audio)]
    PLAN["status"] = None
    log()
    for path in ["voice.elevenlabs.apiKey", "voice.openai.apiKey", "voice.vocabulary", "voice.provider",
                 "voice.language", "voice.openai.model"]:
        call("settings.reset", path=path)
    out["reset"] = tr(audio=audio)
    print(json.dumps(out).replace(wid, "WS"))
    srv.shutdown()


if __name__ == "__main__":
    main()
