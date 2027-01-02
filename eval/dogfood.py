"""Opt-in FeanorFS source transfer and acceptance checks for run.py."""

import argparse
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import stat
import subprocess


def git_paths(root, *flags):
    data = subprocess.check_output(["git", "ls-files", "-z", *flags], cwd=root)
    return {os.fsdecode(name) for name in data.split(b"\0") if name}


def copy_source(root, dest, include):
    """Stage selected working files, including edits and executable intent.

    Never walk ignored trees or follow a replaced parent into a different tree.
    Use fresh private directories for the destination and the receiving mirrors.
    """
    if os.open not in os.supports_dir_fd or not hasattr(os, "O_NOFOLLOW"):
        raise ValueError("source staging needs POSIX descriptor-relative opens")
    tracked = git_paths(root, "--cached") - git_paths(root, "--deleted")
    extras = git_paths(root, "--others", "--exclude-standard")
    selected = set(include)
    if not selected <= tracked | extras:
        raise ValueError("--include requires exact non-ignored working file paths")
    if not tracked:
        raise ValueError("empty source checkout")
    dest.mkdir(mode=0o700)
    directory = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    for name in sorted(tracked | selected):
        path = Path(name)
        if path.is_absolute() or ".." in path.parts or path.as_posix() != name:
            raise ValueError("non-relative source path")
        fd = os.open(root, directory)
        try:
            for part in path.parts[:-1]:
                child = os.open(part, directory, dir_fd=fd)
                os.close(fd)
                fd = child
            handle = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
        finally:
            os.close(fd)
        with os.fdopen(handle, "rb") as source:
            before = os.fstat(source.fileno())
            if not stat.S_ISREG(before.st_mode):
                raise ValueError(f"unsupported source entry {name}")
            target = dest / path
            target.parent.mkdir(parents=True, exist_ok=True)
            with target.open("xb") as out:
                shutil.copyfileobj(source, out)
            if before.st_ctime_ns != os.fstat(source.fileno()).st_ctime_ns:
                raise ValueError(f"source changed while copying {name}")
            target.chmod(0o700 if before.st_mode & 0o111 else 0o600)
    return len(extras - selected)


def validate(scenario):
    if any(scenario.get(key) for key in ("files", "verify_files", "verify", "semantic_conflict")):
        raise ValueError("dogfood uses the checkout and verify_argv instead of fixture files or shell verification")
    args = scenario.get("verify_argv")
    if not isinstance(args, list) or not args or not all(isinstance(s, str) and s for s in args):
        raise ValueError("dogfood needs a trusted, non-empty verify_argv list")
    if len({a["machine"] for a in scenario["agents"]}) < 2:
        raise ValueError("dogfood needs at least two machine names to prove transfer")
    names = {agent["name"] for agent in scenario["agents"]}
    if "dogfood-check" in names or len(names) != len(scenario["agents"]):
        raise ValueError("use distinct agent names and reserve dogfood-check for verification")
    for agent in scenario["agents"]:
        for name in [agent["machine"], agent["name"]]:
            if not name or Path(name).name != name or name in (".", ".."):
                raise ValueError("invalid agent or machine name")
    paths = set(scenario.get("expect", {})) | set(scenario.get("expect_absent", {}))
    if not paths or any(Path(p).is_absolute() or ".." in Path(p).parts or
                        not p or Path(p).as_posix() != p for p in paths):
        raise ValueError("specify exact expected output paths in expect or expect_absent")


def changed_paths(before, after):
    return {entry[0] for entry in set(before).symmetric_difference(after)}


def completed_claims(report):
    if report.get("outcome") != "completed" or not report.get("settled"):
        return 0
    return report.get("completed_claims", 0)


def opencode_command(tmp, model, agent):
    """Use the signed-in OpenCode v2 account with per-agent tool permissions."""
    scope = agent["scope"]
    if not scope or any(not re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9_./-]*", p)
                        or ".." in Path(p).parts or Path(p).as_posix() != p for p in scope):
        raise ValueError("OpenCode needs exact relative file paths without globs")
    config = tmp / f"config-{agent['name']}" / "opencode"
    config.mkdir(parents=True, mode=0o700)
    claim = shlex.join(["feanorfs", "agent", "claim", *scope])
    rules = [{"action": "*", "resource": "*", "effect": "deny"}]
    for action, resources in {
        "read": [*scope, "AGENTS.md", *(str(Path(p).parent / "AGENTS.md") for p in scope)],
        "edit": scope,
        "shell": [claim, *agent.get("check_commands", [])],
    }.items():
        for resource in resources:
            if not resource or "*" in resource or "?" in resource:
                raise ValueError("OpenCode permissions must be literal")
            rules.append({"action": action, "resource": resource, "effect": "allow"})
    (config / "opencode.json").write_text(json.dumps({"permissions": rules, "snapshot": False}),
                                           encoding="utf-8")
    instructions = (f"\nRun exactly `{claim}` in the shell before editing. Stop if refused. "
                    "Your task contains the necessary interface details. Only the exact target "
                    "files and their AGENTS.md instructions are readable. Do not search other "
                    "directories or request other tools. Use write or patch for your files. "
                    "Other agents work concurrently. Do not sync, land, run done, commit or "
                    "start other agents. Exit after checking your changes. ")
    if agent.get("check_commands"):
        instructions += "Check your work with `" + " && ".join(agent["check_commands"]) + "`."
    # Redirect configuration only. A fresh OPENCODE_DB can load stale credentials.
    return ["env", f"XDG_CONFIG_HOME={config.parent}", "OPENCODE_DISABLE_AGENTS_MD=1",
            "OPENCODE_DISABLE_SKILLS=1", "opencode", "run", "--standalone", "--archived",
            "--format", "json", "--model", model, agent["prompt"] + instructions]


def verify_snapshot(machine, command, timeout):
    """Only the live controller can attest that a passing check is still current."""
    result = subprocess.run(
        [str(machine.binary), "--json", "agent", "run", "dogfood-check", "--verify", "--", *command],
        cwd=machine.folder, env=machine.env(), capture_output=True, timeout=timeout,
    )
    if result.returncode:
        return None
    status = json.loads(result.stdout)
    snapshot = status.get("inspected_snapshot")
    if (status.get("outcome") == "verified" and status.get("settled") is True
            and status.get("child_exit") == 0 and status.get("attention") is None
            and isinstance(snapshot, str) and re.fullmatch("[0-9a-f]{64}", snapshot)
            and re.fullmatch("[0-9a-f]{64}", status.get("settled_snapshot") or "")):
        return snapshot
    return None


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Stage this checkout in a fresh trial source folder.")
    parser.add_argument("destination", type=Path, help="new directory in a trusted, joined mirror")
    parser.add_argument("--include", action="append", default=[], help="exact reviewed untracked path")
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    destination = args.destination.resolve()
    if destination == root or root in destination.parents or destination.exists():
        parser.error("Choose a new directory outside the checkout.")
    excluded = copy_source(root, destination, args.include)
    print(f"Staged {destination}. Excluded {excluded} untracked files.")
