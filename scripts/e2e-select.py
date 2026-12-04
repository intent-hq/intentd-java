#!/usr/bin/env python3
"""Choose the standalone e2e probes a change can affect (E2E_CHANGED=1 in scripts/e2e.sh).

A probe that starts its own scratch daemon is skipped when nothing it covers changed since BASE (the last fully
green e2e commit, from target/e2e-green.sha, or E2E_BASE). What a probe covers is read from git history: the
source files that changed in the same commits as the probe file. A probe is kept when its file changed, when one
of those source files changed, when one of its
check lines in e2e.sh changed, or when it has no history. A change to shared code (the build, Main, the store,
RPC, JSON, config, transport, the mock agent or the shared probe helpers) keeps every probe. The shared-daemon
checks in e2e.sh always run. Prints the probe file names to skip, one per line; prints nothing to run all.
Args: repository root."""
import os
import re
import subprocess
import sys

CORE = ("pom.xml", "src/main/resources/", "src/main/java/dev/intentapp/intentd/Main.java",
        "src/main/java/dev/intentapp/intentd/store/", "src/main/java/dev/intentapp/intentd/rpc/",
        "src/main/java/dev/intentapp/intentd/json/", "src/main/java/dev/intentapp/intentd/config/",
        "src/main/java/dev/intentapp/intentd/transport/", "scripts/mock-acp-agent.mjs", "scripts/mock-behavior.json",
        "scripts/eventprobe.py", "scripts/machineprobe.py", "scripts/workersrestartprobe.py")


def git(root, *args):
    return subprocess.run(["git", "-C", root, "--no-pager", *args], capture_output=True, text=True, check=True).stdout


def main():
    root = sys.argv[1]
    base = os.environ.get("E2E_BASE", "").strip()
    if not base:
        try:
            base = open(os.path.join(root, "target", "e2e-green.sha")).read().strip()
        except OSError:
            print("e2e-select: no green base (target/e2e-green.sha); running every probe", file=sys.stderr)
            return
    try:
        git(root, "cat-file", "-e", base + "^{commit}")
    except subprocess.CalledProcessError:
        print("e2e-select: unknown base %s; running every probe" % base, file=sys.stderr)
        return
    changed = set(git(root, "diff", "--name-only", base).split())
    changed |= set(git(root, "ls-files", "--others", "--exclude-standard").split())
    core = sorted(f for f in changed if f.startswith(CORE))
    if core:
        print("e2e-select: shared code changed (%s); running every probe" % ", ".join(core[:3]), file=sys.stderr)
        return
    covers = {}
    files = []
    for line in git(root, "log", "--name-only", "--format=tformat:@").splitlines() + ["@"]:
        if line == "@":
            for probe in (f for f in files if f.startswith("scripts/") and f.endswith("probe.py")):
                covers.setdefault(probe, set()).update(f for f in files if f.startswith("src/"))
            files = []
        elif line:
            files.append(line)
    # A probe whose checks in e2e.sh changed (an expectation, or a new check) runs too.
    owner = {}
    for line in open(os.path.join(root, "scripts", "e2e.sh")):
        m = re.match(r'(\w+)="\$\(timed python3 -I "\$root/scripts/(\w+\.py)"', line)
        if m:
            owner[m.group(1)] = m.group(2)
    touched = set()
    for line in git(root, "diff", "-U0", base, "--", "scripts/e2e.sh").splitlines():
        if line.startswith(("+", "-")) and not line.startswith(("+++", "---")):
            m = re.search(r'"\$(\w+)"\s*$', line) or re.match(r'[+-](\w+)=', line)
            if m and m.group(1) in owner:
                touched.add(owner[m.group(1)])
    skip = []
    for name in sorted(os.listdir(os.path.join(root, "scripts"))):
        probe = "scripts/" + name
        if not name.endswith("probe.py") or probe in changed or name in touched:
            continue
        sources = covers.get(probe)
        if sources and not (sources & changed):
            skip.append(name)
    print("e2e-select: %d changed files since %s; skipping %d probes" % (len(changed), base[:7], len(skip)), file=sys.stderr)
    print("\n".join(skip))


if __name__ == "__main__":
    main()
