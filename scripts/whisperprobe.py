#!/usr/bin/env python3
"""Local Whisper (intentd 639bd657d) as an intentd built without the whisper.cpp engine answers it: voice.provider
offers "whisper" and voice.whisper.model its six models (default base); the whisper provider, voice.whisperModels.list,
.download and .delete (model required) are the unsupported error; hello does not advertise localWhisper.
Args: sock."""
import base64
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    c = Conn(sys.argv[1])
    res = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    out = {}
    listed = call("settings.list")
    rows = listed.get("settings") if isinstance(listed, dict) else listed
    out["settings"] = [[r["path"], r.get("enumValues"), r.get("defaultValue")] for r in rows or []
                       if r.get("path") in ("voice.provider", "voice.whisper.model")]
    out["model"] = call("settings.get", path="voice.whisper.model")["value"]
    audio = base64.b64encode(b"RIFF-fake-audio").decode()
    out["transcribe"] = [call("voice.transcribe", audio=audio, provider="whisper"), call("voice.transcribe", audio=audio, provider="local")]
    out["methods"] = [call("voice.whisperModels.list"), call("voice.whisperModels.download"), call("voice.whisperModels.download", model="base"),
                      call("voice.whisperModels.delete", model=5), call("voice.whisperModels.delete", model="tiny")]
    hello = Conn(sys.argv[1]).call("client.hello", {"protocolVersion": 1, "client": {"name": "whisperprobe", "version": "1"}})
    caps = (((hello.get("result") or {}).get("server") or {}).get("capabilities") or {})
    out["hello"] = ["localWhisper" in caps, "error" in hello]
    print(json.dumps(out))


if __name__ == "__main__":
    main()
