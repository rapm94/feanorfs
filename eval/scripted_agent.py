#!/usr/bin/env python3
"""Deterministic stand-in for a coding agent, run under `feanorfs agent run`.

It follows the loop a real agent is taught: `agent claim` the paths it will
edit (one blocking call), check each write with `agent guard --claim`, edit,
then `agent done` (one call that waits for the edits to land and finishes the
task). A write outside the claimed `scope` is claimed there and then; with an
empty `scope` every file is claimed at its first write, as `--hooks` does. When
a claim is refused as deadlocked it does what the message says: `agent done`,
then one claim for every path it still needs. It prints one JSON line with its
own counters on exit.

An edit is `write` (whole file), `insert_after` (an exact line), or `replace`
(exact text, once unless `all`). `first_of` lists alternative edits and takes
the first that fits the files as they are when the agent's turn comes (its
`when` text is present and its `replace` text exists): the stand-in for an
agent reading a file before it edits it.
"""

import json
import os
import subprocess
import sys
import time
from pathlib import Path

POLL_SECONDS = 0.5
CLAIM_PENDING = 3


def ff(*args, check=True):
    result = subprocess.run(
        [os.environ["FEANORFS_EVAL_BIN"], *args],
        capture_output=True,
        text=True,
    )
    if check and result.returncode != 0:
        raise SystemExit(f"feanorfs {' '.join(args)} failed: {result.stderr.strip()}")
    return result


def read(path):
    return path.read_text(encoding="utf-8") if path.is_file() else ""


def choose(edit, root=Path(".")):
    for option in edit.get("first_of", [edit]):
        if all(text in read(root / rel) for rel, text in option.get("when", {}).items()) and (
                "replace" not in option or option["replace"] in read(root / option["path"])):
            return option
    raise ValueError(f"no edit fits the files: {json.dumps(edit)}")


def apply_edit(edit, root=Path(".")):
    edit = choose(edit, root)
    path = root / edit["path"]
    path.parent.mkdir(parents=True, exist_ok=True)
    if "write" in edit:
        text = edit["write"]
    elif "replace" in edit:
        text = read(path)
        if not edit.get("all") and text.count(edit["replace"]) != 1:
            raise ValueError(f"ambiguous replace in {edit['path']}: {edit['replace']!r}")
        text = text.replace(edit["replace"], edit["with"])
    else:
        lines = read(path).splitlines(keepends=True)
        anchor = edit["insert_after"]
        index = next((i for i, line in enumerate(lines) if line.rstrip("\n") == anchor), None)
        if index is None:
            raise ValueError(f"missing anchor in {edit['path']}: {anchor!r}")
        lines.insert(index + 1, edit["text"] + "\n")
        text = "".join(lines)
    path.write_text(text, encoding="utf-8")


def claim(paths, timeout):
    deadline = time.monotonic() + timeout
    while paths:
        claimed = ff("agent", "claim", *paths, "--timeout", "30", check=False)
        if claimed.returncode == 0:
            break
        if claimed.returncode != CLAIM_PENDING or time.monotonic() > deadline:
            raise SystemExit(f"claim failed: {claimed.stdout.strip()} {claimed.stderr.strip()}")


def finish(timeout):
    ff("agent", "done", "--verification", "skipped", "--summary", "scripted edits applied",
       "--timeout", str(int(timeout)))


def main():
    scenario = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
    name = os.environ["FEANORFS_AGENT"]
    agent = next(a for a in scenario["agents"] if a["name"] == name)
    timeout = float(os.environ.get("FEANORFS_EVAL_STEP_TIMEOUT", "120"))
    counters = {"agent": name, "guard_blocks": 0, "tokens": 0}

    claim(agent["scope"], timeout)
    for index, edit in enumerate(agent["edits"]):
        # A successful guard can also have blocked while the worktree
        # refreshed. Re-evaluate the whole choice before using its path.
        chosen = choose(edit)
        deadline = time.monotonic() + timeout
        while True:
            guard = ff("agent", "guard", "--claim", chosen["path"], check=False)
            if guard.returncode == 0:
                approved_path = chosen["path"]
                chosen = choose(edit)
                if chosen["path"] == approved_path:
                    break
                if time.monotonic() >= deadline:
                    raise SystemExit("edit target changed repeatedly during claim")
                continue
            if guard.returncode != 2 or time.monotonic() >= deadline:
                raise SystemExit(f"guard failed or timed out: {guard.stderr.strip()}")
            counters["guard_blocks"] += 1
            if "claim deadlocked" in guard.stderr:
                finish(timeout)
                claim(sorted({option["path"] for rest in agent["edits"][index:]
                              for option in rest.get("first_of", [rest])}), timeout)
            else:
                time.sleep(POLL_SECONDS)
            chosen = choose(edit)
        apply_edit(chosen)

    finish(timeout)
    print(json.dumps(counters))


if __name__ == "__main__":
    main()
