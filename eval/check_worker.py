#!/usr/bin/env python3
"""Exercise an already authorized Fedora runner via FeanorFS only."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from collections import Counter
import hashlib
import json
import os
import stat
from pathlib import Path
import subprocess as sp
import time


def require(condition, problem):
    if not condition:
        raise SystemExit(problem)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--feanorfs", default="feanorfs")
    parser.add_argument("--oracle", type=Path, required=True)
    parser.add_argument("--pool", action="store_true", help="race two authorized workers and check routing")
    args = parser.parse_args()
    root = args.folder.resolve(strict=True)
    oracle = args.oracle.resolve(strict=True)

    def cli(*command):
        raw = sp.check_output([args.feanorfs, "--json", *command], cwd=root,
                              timeout=480, stdin=sp.DEVNULL)
        return json.loads(raw)

    def verify(data):
        sp.run([oracle], input=data, check=True, timeout=10)

    def dispatch(capability, task, expected):
        before = time.monotonic()
        sent = cli("agent", "send", "live:" + capability, "--from", "human",
                   "--kind", "request", task)
        request = sent["message_id"]
        print(task, request, flush=True)
        require(sent.get("routed_to") == "fedora", "Unexpected worker")
        report = cli("agent", "workers", "--for", "human", "--request", request,
                     "--wait", "425")
        job, = report["jobs"]
        require(not report["projection_incomplete"] and job["request"] == request
                and job["agent"] == "fedora" and job["state"] == expected,
                f"Unexpected state {job['state']}. Inspect the request before retrying.")
        # Give the runner time to close its local execution record before the
        # next live dispatch. Re-check the terminal after observing idle.
        for _ in range(5):
            workers = cli("agent", "workers", "--for", "human")["workers"]
            if any(w["agent"] == "fedora" and w["state"] == "idle" for w in workers):
                break
        else:
            raise SystemExit("Worker did not return to idle")
        inbox = cli("agent", "inbox", "--for", "human", "--after", request, "--limit", "1000")
        replies = [m for m in inbox["messages"] if m.get("reply_to") == request
                   and m["from"] == "fedora" and m["to"] == "human"
                   and m["kind"] in ("result", "blocked")]
        require(not inbox["cursor_reset"] and len(replies) == 1
                and replies[0]["message_id"] == job["reply"], "Ambiguous delivery")
        require(not cli("conflicts"), "Workspace has conflicts")
        print(expected, round(time.monotonic() - before, 2), "seconds including idle check", flush=True)
        return job

    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    with os.fdopen(os.open(root / "paths.tsv", flags), "rb") as source:
        require(stat.S_ISREG(os.fstat(source.fileno()).st_mode), "Expected regular path cases")
        cases = source.read(65537)
        require(len(cases) <= 65536, "Oversized path cases")
    verify(cases)
    roster = cli("agent", "workers", "--for", "human")
    require(any(w["agent"] == "fedora" and w["state"] == "idle" for w in roster["workers"]),
            "Expected an idle Fedora worker")
    if args.pool:
        pool = {w["agent"] for w in roster["workers"]
                if w["state"] == "idle" and "check-paths" in w.get("tasks", {})}
        require(pool == {"mac", "fedora"}, "Expected both trial workers idle")
        waiting = cli("agent", "queue", "check-paths", "--for", "human", "--require", "unavailable-trial")
        cancelled = cli("agent", "queue", "--for", "human", "--cancel", waiting["request"])
        require(cancelled["entries"][0]["state"] == "cancelled", "Cancellation lost")

        def submit(options):
            return cli("agent", "queue", "check-paths", "--for", "human", *options)["request"]

        with ThreadPoolExecutor(max_workers=4) as executor:
            ids = list(executor.map(submit, [()] * 6 + [("--to", "fedora"), ("--require", "macos")]))
        require(len(set(ids)) == len(ids), "Duplicate receipt")
        winners = []
        for request in ids:
            report = cli("agent", "workers", "--for", "human", "--request", request, "--wait", "90")
            job, = report["jobs"]
            print(request, job["agent"], job["state"], flush=True)
            require(job["state"] == "result" and hashlib.sha256(cases).hexdigest() in job["summary"],
                    "Missing result or incorrect digest")
            winners.append(job["agent"])
        require(set(winners[:-2]) == pool and winners[-2:] == ["fedora", "mac"], "Routing mismatch")
        inbox = cli("agent", "inbox", "--for", "human", "--limit", "1000")
        for request, winner in zip(ids, winners):
            replies = [m for m in inbox["messages"] if m.get("reply_to") == request]
            picks = [m["from"] for m in replies if m["body"].startswith('ffqueue1:{"event":"pick"')]
            terminals = [m["from"] for m in replies if m["kind"] in ("result", "blocked")]
            require(picks == terminals == [winner], "Duplicate pickup or terminal")
        require(not cli("conflicts"), "Workspace has conflicts")
        print("Shared wins", dict(Counter(winners[:-2])), "target and capability matched, one terminal per job")
        return

    checked = dispatch("linux-paths", "check-paths", "result")
    require(f"for {len(cases.splitlines())} cases" in checked["summary"]
            and hashlib.sha256(cases).hexdigest() in checked["summary"],
            "Worker checked different inputs")
    rejected = dispatch("linux-paths", "unknown-task", "blocked")
    require(rejected["summary"] == "Unknown or disabled task", "Unexpected rejection")


if __name__ == "__main__":
    main()
