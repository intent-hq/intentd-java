#!/usr/bin/env python3
"""git.stageHunk / git.unstageHunk: one hunk of a two-hunk change staged and unstaged, and the
patch checks (missing header, another file, an unappliable hunk). Args: sock, scratch dir."""
import json
import os
import subprocess
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def git(repo, *args):
    return subprocess.run(["git", "-C", repo, *args], capture_output=True, text=True, check=False).stdout


def main():
    c = Conn(sys.argv[1])
    res = lambda r: [r["error"]["code"], r["error"]["message"][:90]] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    os.makedirs(sys.argv[2], exist_ok=True)
    repo = tempfile.mkdtemp(dir=sys.argv[2])
    env = ["-c", "user.name=Probe", "-c", "user.email=probe@example.com"]
    subprocess.run(["git", "init", "-q", "-b", "main", repo], check=True)
    with open(os.path.join(repo, "a.txt"), "w") as f:
        f.write("".join(f"line {i}\n" for i in range(1, 21)))
    git(repo, "add", "a.txt")
    subprocess.run(["git", "-C", repo, *env, "commit", "-q", "-m", "init"], check=True)
    with open(os.path.join(repo, "a.txt"), "w") as f:
        f.write("".join(("FIRST\n" if i == 2 else "LAST\n" if i == 19 else f"line {i}\n") for i in range(1, 21)))
    ws = call("workspace.create", title="Hunks", repositoryPath=repo, skipWorktree=True)["workspace"]["id"]
    diff = git(repo, "diff", "-U1", "a.txt")
    head, _, body = diff.partition("@@")
    hunks = ["@@" + h for h in body.split("\n@@")]
    first = head + hunks[0].rstrip("\n") + "\n"
    out = {"hunks": len(hunks)}
    out["stage"] = call("git.stageHunk", workspaceId=ws, filePath="a.txt", hunkPatch=first)
    cached = git(repo, "diff", "--cached")
    out["cached"] = ["+FIRST" in cached, "+LAST" in cached]
    out["unstage"] = call("git.unstageHunk", workspaceId=ws, filePath="a.txt", hunkPatch=first)
    out["cachedAfter"] = git(repo, "diff", "--cached") == ""
    out["errors"] = [call("git.stageHunk", workspaceId=ws, filePath="a.txt", hunkPatch=hunks[0]),
                     call("git.stageHunk", workspaceId=ws, filePath="b.txt", hunkPatch=first),
                     call("git.stageHunk", workspaceId=ws, filePath="a.txt", hunkPatch=head + "@@ -50,1 +50,1 @@\n-nope\n+yes\n")[0],
                     call("git.stageHunk", workspaceId=ws, filePath="a.txt"),
                     call("git.stageHunk", workspaceId=ws, filePath=" ", hunkPatch=first)]
    print(json.dumps(out).replace(ws, "WS"))


if __name__ == "__main__":
    main()
