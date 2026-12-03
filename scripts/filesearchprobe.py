#!/usr/bin/env python3
"""search.fileNames / search.inFiles / search.codebase over a worktree: gitignore and hidden files,
globs, smart case, regex, limits and the parameter errors. Args: sock, scratch dir."""
import json
import os
import subprocess
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def git(cwd, *args):
    subprocess.run(["git", "-c", "user.name=e2e", "-c", "user.email=e2e@example.com", *args], cwd=cwd, check=True,
                   capture_output=True)


def write(root, rel, text):
    path = os.path.join(root, rel)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    open(path, "w").write(text)


def main():
    c = Conn(sys.argv[1])
    res = lambda r: [r["error"]["code"], r["error"]["message"]] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    os.makedirs(sys.argv[2], exist_ok=True)
    repo = os.path.realpath(tempfile.mkdtemp(dir=sys.argv[2]))
    git(repo, "init", "-q", "-b", "main")
    write(repo, "README.md", "hello\n")
    git(repo, "add", ".")
    git(repo, "commit", "-q", "-m", "init")
    ws = call("workspace.create", title="Find", repositoryPath=repo, branch="find", skipBaseRefresh=True)["workspace"]
    wt = ws.get("worktreePath") or ws.get("path")
    ws = ws["id"]
    write(wt, ".gitignore", "build/\n*.log\n!keep.log\n")
    write(wt, "src/main.rs", "fn main() {\n    let Alpha = 1;\n    println!(\"alpha beta\");\n}\n")
    write(wt, "src/lib/util.rs", "pub struct Helper;\n// alpha in a comment\n")
    write(wt, "docs/Guide.MD", "Alpha guide\n")
    write(wt, "build/out.rs", "alpha generated\n")
    write(wt, "debug.log", "alpha log\n")
    write(wt, "keep.log", "alpha kept\n")
    write(wt, ".hidden/secret.rs", "alpha hidden\n")
    out = {
        "namesSub": call("search.fileNames", workspaceId=ws, pattern="RS"),
        "namesGlob": call("search.fileNames", workspaceId=ws, pattern="*.md"),
        "namesLimit": call("search.fileNames", workspaceId=ws, pattern="r", limit=1),
        "namesBadGlob": call("search.fileNames", workspaceId=ws, pattern="[abc"),
        "namesNoPattern": call("search.fileNames", workspaceId=ws),
        "inSmart": call("search.inFiles", workspaceId=ws, query="alpha"),
        "inUpper": call("search.inFiles", workspaceId=ws, query="Alpha"),
        "inCase": call("search.inFiles", workspaceId=ws, query="alpha", opts={"caseSensitive": True, "globs": ["*.rs"]}),
        "inRegex": call("search.inFiles", workspaceId=ws, query="struct \\w+", opts={"regex": True}),
        "inBadRegex": call("search.inFiles", workspaceId=ws, query="(", opts={"regex": True}),
        "inBadOpts": call("search.inFiles", workspaceId=ws, query="x", opts={"regex": "yes"}),
        "inMax": call("search.inFiles", workspaceId=ws, query="alpha", opts={"maxResults": 1}),
        "codebase": call("search.codebase", workspaceId=ws, query="Helper"),
    }
    s = json.dumps(out)
    s = s.replace(ws, "WS")
    import re
    s = re.sub(r'"requestId": "srch-[0-9a-f-]+"', '"requestId": "R"', s)
    print(s)


if __name__ == "__main__":
    main()
