#!/usr/bin/env python3
"""Truncated and bounded note reads over the Unix socket, for scripts/e2e.sh. Each command prints one line."""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402

WS = "java-port"
BUDGET = 480_000


def note_with(c, title, content):
    """A note holding exactly `content` (note.update stores it as sent; note.create trims edges)."""
    nid = c.call("note.create", {"workspaceId": WS, "title": title})["result"]["note"]["id"]
    c.call("note.update", {"workspaceId": WS, "noteId": nid, "content": content})
    return nid


def fixtures(path, fixture):
    """Every frozen cut-rule vector, through note.get maxContentBytes."""
    c = Conn(path)
    spec = json.load(open(fixture))
    bad = []
    for case in spec["cases"]:
        nid = note_with(c, "fx-" + case["id"], case["content"])
        row = c.call("note.get", {"workspaceId": WS, "noteId": nid, "maxContentBytes": case["maxContentBytes"]})["result"]["note"]
        got = {k: row[k] for k in ("content", "contentTruncated", "contentBytes") if k in row}
        if got != case["expect"]:
            bad.append({"id": case["id"], "got": got})
    errors = set()
    for value in spec["invalidMaxContentBytes"]:
        r = c.call("note.get", {"workspaceId": WS, "noteId": "spec", "maxContentBytes": value})
        errors.add(r.get("error", {}).get("message"))
    base_errors = set()
    nid = note_with(c, "fx-base", "abc")
    for value in spec["invalidBaseContentBytes"]:
        for method, extra in (("note.setContent", {}), ("note.update", {})):
            r = c.call(method, {"workspaceId": WS, "noteId": nid, "content": "abcd", "baseContentBytes": value, **extra})
            base_errors.add(r.get("error", {}).get("message"))
    print(json.dumps({"cases": len(spec["cases"]), "failed": bad, "maxErrors": sorted(map(str, errors)),
                      "baseErrors": sorted(map(str, base_errors))}, ensure_ascii=False))


def bounded(path):
    """A note over the read budget: cut default read, offset walk, guards, and the write guard."""
    c = Conn(path)
    line = "é😀 bounded line with multibyte text\n"
    content = line * 20000  # ~ 840 KB
    full = content.encode()
    nid = note_with(c, "big", content)
    row = c.call("note.get", {"workspaceId": WS, "noteId": nid})["result"]["note"]
    first = dict(row)
    pieces, offsets, reads, rev = [], [], 0, row["rev"]
    while True:
        reads += 1
        pieces.append(row["content"].encode())
        offsets.append((row["contentOffset"], row["nextContentOffset"]))
        assert row["rev"] == rev and row["contentTruncated"] is True and row["contentBytes"] == len(full)
        assert len(json.dumps(row, ensure_ascii=False, separators=(",", ":")).encode()) <= BUDGET
        if row["nextContentOffset"] is None:
            break
        row = c.call("note.get", {"workspaceId": WS, "noteId": nid, "contentOffset": row["nextContentOffset"]})["result"]["note"]
    rebuilt = b"".join(pieces) == full
    capped = c.call("note.get", {"workspaceId": WS, "noteId": nid, "contentOffset": 10, "maxContentBytes": 100})["result"]["note"]
    mid_char = c.call("note.get", {"workspaceId": WS, "noteId": nid, "contentOffset": 1})
    past_end = c.call("note.get", {"workspaceId": WS, "noteId": nid, "contentOffset": len(full)})
    zero = c.call("note.get", {"workspaceId": WS, "noteId": nid, "contentOffset": 0})
    small = note_with(c, "small", "short\n")
    small_offset = c.call("note.get", {"workspaceId": WS, "noteId": small, "contentOffset": 2})["result"]["note"]
    guard_set = c.call("note.setContent", {"workspaceId": WS, "noteId": nid, "content": content + "x"})
    guard_upd = c.call("note.update", {"workspaceId": WS, "noteId": nid, "content": content + "x"})
    meta = c.call("note.update", {"workspaceId": WS, "noteId": nid, "title": "big renamed"})
    ok_set = c.call("note.setContent", {"workspaceId": WS, "noteId": nid, "content": content + "y", "baseContentBytes": len(full)})
    print(json.dumps({
        "reads": reads,
        "rebuilt": rebuilt,
        "firstKeys": list(first)[-4:],
        "firstOffsets": offsets[0],
        "lastNext": offsets[-1][1],
        "capped": {k: capped[k] for k in ("contentOffset", "nextContentOffset", "contentBytes")} | {"len": len(capped["content"].encode())},
        "midChar": mid_char["error"]["message"],
        "pastEnd": past_end["error"]["message"],
        "zero": zero["error"]["message"],
        "smallOffset": {k: small_offset.get(k) for k in ("content", "contentTruncated", "contentBytes", "contentOffset", "nextContentOffset")},
        "guardSet": guard_set["error"]["data"],
        "guardUpdate": guard_upd["error"]["data"],
        "guardMessage": guard_set["error"]["message"],
        "metadataUnguarded": "result" in meta,
        "guardedWrite": ok_set.get("result", {}).get("rev"),
    }, ensure_ascii=False))


def listing(path):
    """note.list paging: limit, nextToken walk, invalid tokens, budget stop, cut first row, slim order."""
    c = Conn(path)
    ws = c.call("workspace.create", {"title": "Paging"})["result"]["workspace"]["id"]
    ids = [c.call("note.create", {"workspaceId": ws, "title": f"p{i}", "content": f"body {i}"})["result"]["note"]["id"] for i in range(5)]
    seen, token, pages = [], None, 0
    while True:
        params = {"workspaceId": ws, "limit": 2}
        if token:
            params["nextToken"] = token
        r = c.call("note.list", params)["result"]
        pages += 1
        seen += [n["id"] for n in r["notes"]]
        token = r["nextToken"]
        if token is None:
            break
    first_token = c.call("note.list", {"workspaceId": ws, "limit": 1})["result"]["nextToken"]
    other = c.call("note.list", {"workspaceId": WS, "nextToken": first_token})
    garbage = c.call("note.list", {"workspaceId": ws, "nextToken": "nope"})
    empty_tok = c.call("note.list", {"workspaceId": ws, "nextToken": ""})
    zero = c.call("note.list", {"workspaceId": ws, "limit": 0})
    clamp = c.call("note.list", {"workspaceId": ws, "limit": 100000})["result"]
    no_ws = c.call("note.list", {})
    big = "x" * 300_000
    ws2 = c.call("workspace.create", {"title": "Budget"})["result"]["workspace"]["id"]
    for t in ("b1", "b2"):
        nid = c.call("note.create", {"workspaceId": ws2, "title": t})["result"]["note"]["id"]
        c.call("note.update", {"workspaceId": ws2, "noteId": nid, "content": big})
    budget_page = c.call("note.list", {"workspaceId": ws2})["result"]
    huge = "y" * 600_000
    ws3 = c.call("workspace.create", {"title": "Huge"})["result"]["workspace"]["id"]
    for note in c.call("note.list", {"workspaceId": ws3})["result"]["notes"]:
        c.call("note.update", {"workspaceId": ws3, "noteId": note["id"], "content": huge})
    huge_page = c.call("note.list", {"workspaceId": ws3})["result"]
    slim = c.call("note.list", {"workspaceId": ws, "projection": "slim", "limit": 1})["result"]["notes"][0]
    print(json.dumps({
        "walk": set(ids) <= set(seen) and len(seen) == len(set(seen)) == 6,
        "count": len(seen), "pages": pages,
        "otherWorkspace": other["error"]["message"], "garbage": garbage["error"]["message"],
        "emptyToken": empty_tok["error"]["message"], "zeroLimit": zero["error"]["message"],
        "clamped": len(clamp["notes"]), "noWorkspace": no_ws["error"]["message"],
        "budgetRows": len(budget_page["notes"]), "budgetNext": budget_page["nextToken"] is not None,
        "hugeRow": {k: huge_page["notes"][0].get(k) for k in ("contentTruncated", "contentBytes")},
        # take_page leaves budget - 3 bytes for a first row; the cut fills it to within a few bytes.
        "hugeRowTight": BUDGET - 3 - 16 <= len(json.dumps(huge_page["notes"][0], ensure_ascii=False, separators=(",", ":")).encode()) <= BUDGET - 3,
        "hugeFits": len(json.dumps(huge_page, separators=(",", ":")).encode()) <= BUDGET + 64,
        "slimKeys": list(slim)[:5],
    }, ensure_ascii=False))


def tasks(path):
    """note.listTasks with one checkbox line larger than the read budget: split and resumed in its text."""
    c = Conn(path)
    text = "é" * 300_000  # 600,000 bytes
    nid = note_with(c, "huge task", "- [ ] small\n- [x] " + text + "\n- [ ] after")
    pages, rows, token = 0, [], None
    while True:
        params = {"workspaceId": WS, "noteId": nid}
        if token:
            params["nextToken"] = token
        r = c.call("note.listTasks", params)["result"]
        pages += 1
        rows += r["tasks"]
        token = r["nextToken"]
        if token is None or pages > 10:
            break
    line2 = [r for r in rows if r["lineNumber"] == 2]
    print(json.dumps({
        "pages": pages,
        "lines": [r["lineNumber"] for r in rows],
        "rebuilt": "".join(r["text"] for r in line2) == text,
        "firstCut": {k: line2[0].get(k) for k in ("textTruncated", "textOffset")},
        "resumeOffset": line2[1].get("textOffset") if len(line2) > 1 else None,
    }))


def attribution(path):
    """note.lineAttribution: per-version attribution, key order, paging, the debounced recompute and its event."""
    c = Conn(path)
    nid = note_with(c, "attr", "a\nb")
    before = c.call("note.lineAttribution.load", {"workspaceId": WS, "noteId": nid})["result"]
    __import__("time").sleep(0.02)  # distinct version timestamps
    c.call("note.update", {"workspaceId": WS, "noteId": nid, "content": "a\nB\nc"})
    versions = c.call("note.listVersions", {"workspaceId": WS, "noteId": nid})["result"]
    now = c.call("note.lineAttribution.computeNow", {"workspaceId": WS, "noteId": nid})["result"]
    data = c.call("note.lineAttribution.load", {"workspaceId": WS, "noteId": nid})["result"]
    from datetime import datetime
    def ms(iso):  # intentd's iso_to_epoch_ms: whole milliseconds, fraction of any length
        whole, _, frac = iso.rstrip("Z").partition(".")
        base = int(datetime.fromisoformat(whole + "+00:00").timestamp()) * 1000
        return base + int((frac + "000")[:3])
    by_ms = {}
    for v in versions:
        by_ms[ms(v["date"])] = v["v"]  # a later version in the same millisecond wins
    line_versions = {k: by_ms.get(a["timestamp"]) for k, a in data["attributions"].items()}
    big = note_with(c, "attr-big", "\n".join(f"line {i}" for i in range(1, 12)))
    c.call("note.lineAttribution.computeNow", {"workspaceId": WS, "noteId": big})
    full = c.call("note.lineAttribution.load", {"workspaceId": WS, "noteId": big})["result"]
    page = c.call("note.lineAttribution.load", {"workspaceId": WS, "noteId": big, "maxLines": 2})["result"]
    tail = c.call("note.lineAttribution.load", {"workspaceId": WS, "noteId": big, "startLine": 10})["result"]
    sub = Conn(path)
    sub.call("events.subscribe", {"eventTypes": ["line-attribution:updated"], "workspaceId": WS})
    fresh = note_with(c, "attr-debounce", "x\ny")
    import time
    time.sleep(1.2)
    debounced = c.call("note.lineAttribution.load", {"workspaceId": WS, "noteId": fresh})["result"]
    events = [p["event"] for p in sub.events(timeout=1.0) if p["event"]["data"]["noteId"] == fresh]
    meta_only = note_with(c, "attr-meta", "m")
    time.sleep(1.0)
    c.call("note.lineAttribution.computeNow", {"workspaceId": WS, "noteId": meta_only})
    stamp = c.call("note.lineAttribution.load", {"workspaceId": WS, "noteId": meta_only})["result"]["computedAt"]
    c.call("note.updateMetadata", {"workspaceId": WS, "noteId": meta_only, "title": "renamed"})
    time.sleep(1.0)
    stamp_after = c.call("note.lineAttribution.load", {"workspaceId": WS, "noteId": meta_only})["result"]["computedAt"]
    print(json.dumps({
        "before": before,
        "computeNow": now,
        "lineVersions": line_versions,
        "author": data["attributions"]["1"]["author"],
        "keyOrder": list(full["attributions"]),
        "page": {"keys": list(page["attributions"]), "truncated": page.get("truncated"), "nextStartLine": page.get("nextStartLine")},
        "fromLine10": list(tail["attributions"]),
        "debounced": debounced is not None and len(debounced["attributions"]) == 2,
        "event": events[0]["type"] if events else None,
        "metadataOnly": stamp == stamp_after,
    }))


def main():
    path, cmd = sys.argv[1], sys.argv[2]
    if cmd == "fixtures":
        fixtures(path, sys.argv[3])
    elif cmd == "bounded":
        bounded(path)
    elif cmd == "listing":
        listing(path)
    elif cmd == "tasks":
        tasks(path)
    elif cmd == "attribution":
        attribution(path)
    else:
        sys.exit(f"unknown command {cmd}")


if __name__ == "__main__":
    main()
