#!/usr/bin/env python3
"""fal.ai dictation (intentd 90a076fdb, providers/fal.rs) against a loopback stub on the e2e GitHub port
(INTENTD_TEST_VOICE_API_URL, a Java-only seam; never fal.run): without a key it is voice-no-api-key naming
voice.fal.apiKey and FAL_KEY; with the saved key each model gets one JSON POST to <base>/<model> with
"Authorization: Key <key>" and the audio as a data URL. Scribe v2 takes language_code and the sanitized keyterms,
Scribe v1 no keyterms, Wizper always sends language (null keeps auto-detection), Cohere only a set language;
Canary answers output and a partial transcript is refused; HTTP errors map to auth, model and rate-limit errors.
Args: sock, stub port."""
import base64
import json
import os
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402

LOG = []
PLAN = {"status": None, "partial": False}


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
        n = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(n) or b"{}")
        LOG.append([self.path, self.headers.get("Authorization"), self.headers.get("Content-Type"), body])
        if PLAN["status"]:
            return self.reply(PLAN["status"], {"detail": "nope"})
        if self.path.startswith("/voice/fal-ai/speech-to-text"):
            return self.reply(200, {"output": "hello from canary", "partial": PLAN["partial"]})
        return self.reply(200, {"text": "hello from " + self.path.rsplit("/", 1)[-1]})


def main():
    srv = ThreadingHTTPServer(("127.0.0.1", int(sys.argv[2])), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    c = Conn(sys.argv[1])
    res = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    audio = base64.b64encode(b"RIFF-fake-audio").decode()
    tr = lambda **p: call("voice.transcribe", audio=audio, **p)

    def log():
        out = list(LOG)
        LOG.clear()
        return out

    out = {}
    catalog = call("settings.list")
    rows = catalog.get("settings") if isinstance(catalog, dict) else catalog
    out["catalog"] = [[r.get("path"), r.get("enumValues"), r.get("defaultValue"), r.get("sensitive")]
                      for r in rows or [] if str(r.get("path", "")).startswith("voice.fal") or r.get("path") == "voice.provider"]
    out["noKey"] = [tr(provider="fal"), log()]
    call("settings.update", changes=[{"path": "voice.fal.apiKey", "value": "fal-key"},
                                     {"path": "voice.vocabulary", "value": ["Intent", "a<b>c"]},
                                     {"path": "voice.provider", "value": "fal"}])
    out["scribeV2"] = [tr(mimeType="audio/wav", language="de", context={"keyterms": ["{quux}"]}), log()]
    models = {}
    for model in ["fal-ai/elevenlabs/speech-to-text", "fal-ai/wizper", "fal-ai/cohere-transcribe", "fal-ai/speech-to-text/turbo"]:
        call("settings.update", changes=[{"path": "voice.fal.model", "value": model}])
        models[model] = [tr(), tr(language="it"), [[x[0], x[3].get("language", "absent"), x[3].get("language_code", "absent"),
                                                    "keyterms" in x[3]] for x in log()]]
    out["models"] = models
    PLAN["partial"] = True
    out["partial"] = tr()
    PLAN["partial"] = False
    errs = []
    for status in (401, 404, 429, 500):
        PLAN["status"] = status
        errs.append(tr()[2])
    PLAN["status"] = None
    out["httpErrors"] = errs
    out["badModel"] = call("settings.update", changes=[{"path": "voice.fal.model", "value": "fal-ai/nope"}])
    log()
    for path in ["voice.fal.apiKey", "voice.fal.model", "voice.vocabulary", "voice.provider"]:
        call("settings.reset", path=path)
    out["reset"] = [tr(provider="fal")[2]["code"], log()]
    print(json.dumps(out))
    srv.shutdown()


if __name__ == "__main__":
    main()
