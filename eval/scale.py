#!/usr/bin/env python3
"""Exercise concurrent disjoint claims on one loopback hub, one home per agent."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

from run import HERE, positive


def scenario(count):
    agents, expected = [], {}
    for index in range(count):
        name = f"worker-{index:02}"
        path = f"output/{name}.txt"
        expected[path] = f"completed {name}\n"
        agents.append({"name": name, "machine": name, "scope": [path],
                       "edits": [{"path": path, "write": expected[path]}]})
    check = ("from pathlib import Path\n"
             f"expected = {expected!r}\n"
             "actual = {p.as_posix(): p.read_text() for p in Path('output').glob('*')}\n"
             "if actual != expected: raise SystemExit(1)\n")
    return {"name": f"disjoint-{count}", "files": {"README": "scale fixture\n"},
            "agents": agents, "verify": "python3 eval_check.py",
            "verify_files": {"eval_check.py": check},
            "expect": {path: [content] for path, content in expected.items()}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--agents", type=positive, nargs="+", default=[2, 4, 8, 16, 32])
    parser.add_argument("--repeat", type=positive, default=1)
    parser.add_argument("--timeout", type=positive, default=300)
    parser.add_argument("--bin", type=Path, default=HERE.parent / "target/debug/feanorfs")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="feanorfs-scale-") as directory:
        paths = []
        for count in args.agents:
            path = Path(directory) / f"{count}.json"
            path.write_text(json.dumps(scenario(count)), encoding="utf-8")
            paths.append(str(path))
        env = os.environ.copy()
        env.setdefault("TOKIO_WORKER_THREADS", "2")
        return subprocess.call([sys.executable, str(HERE / "run.py"), *paths,
                                "--bin", str(args.bin), "--mode", "feanorfs",
                                "--repeat", str(args.repeat), "--timeout", str(args.timeout)],
                               env=env)


if __name__ == "__main__":
    sys.exit(main())
