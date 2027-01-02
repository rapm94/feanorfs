#!/usr/bin/env python3
"""FeanorFS multi-agent evaluation harness.

Runs each scenario three ways and reports comparable metrics:

* ``feanorfs``: every machine gets its own FEANORFS_HOME and Git clone, one
  HTTP hub connects them, agents run under ``feanorfs agent run``, and an
  auto-coordinator stands in for the human (its decisions are counted apart
  from human interruptions).
* ``worktrees``: the same agents work in Git worktrees on separate branches
  that are merged afterwards; every merge conflict counts as an interruption
  and the harness aborts that merge. Its branch is still recoverable.
* ``worktrees-resolve``: the same, except that one more agent is asked to
  finish each merge that conflicts. Only a merge it cannot finish counts as an
  interruption and omits the corresponding edits from the final tree.

Agents are either the deterministic ``scripted_agent.py`` or a real harness
given with ``--agent-cmd`` (``{prompt}``, ``{name}``, and ``{machine}`` are
substituted, shell-quoted). Stdout carries one JSON object per run; with more
than one scenario or ``--repeat``, a summary table follows on stderr. Runs
happen in a fixed order: repeat, then scenario, then mode.
"""

import argparse
import hashlib
import json
import os
import secrets
import shlex
import shutil
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import dogfood
from scripted_agent import apply_edit

HERE = Path(__file__).resolve().parent
MODES = ("feanorfs", "worktrees", "worktrees-resolve")
POLL_SECONDS = 0.5
VERIFY_TIMEOUT_SECONDS = 120
# A free port is only reserved once its hub listens on it.
HUB_START = threading.Lock()

PROMPT = """You are coding agent `{name}` on machine `{machine}` in a FeanorFS \
workspace shared with other agents. Task: {task}
Before editing a file, run `feanorfs agent claim <path>`; it waits until the \
file is yours. Exiting when finished releases it."""

PLAIN_PROMPT = """You are coding agent `{name}`. Task: {task}
Edit the files in the current directory; do not commit."""

# The tasks stand in for the commit messages a real merge would have.
RESOLVE_TASK = """Finish a Git merge that stopped on conflicts in {paths}. Edit \
the files so that the result does everything both sides were asked to do, and \
leave no conflict markers.
Asked of the branch being merged: {task}
Asked of the branches already merged:
{merged}"""


def git(cwd, *args):
    return subprocess.run(
        ["git", "-c", "user.name=eval", "-c", "user.email=eval@example.invalid", *args],
        cwd=cwd, check=True, capture_output=True, text=True,
    ).stdout


def write_fixture(root, files):
    for rel, text in files.items():
        path = root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def wait_port(port, hub, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline and hub.poll() is None:
        with socket.socket() as sock:
            if sock.connect_ex(("127.0.0.1", port)) == 0:
                return
        time.sleep(0.2)
    raise SystemExit(f"hub did not listen on {port}")


def lost_edits(root, scenario):
    """Counts `expect` strings that are missing and `expect_absent` strings (a
    deletion or rename that was undone) that are still there."""
    lost = 0
    for key, wanted in (("expect", True), ("expect_absent", False)):
        for rel, needles in scenario.get(key, {}).items():
            path = root / rel
            text = path.read_text(encoding="utf-8") if path.exists() else ""
            lost += sum((needle in text) is not wanted for needle in needles)
    return lost


def tree_digest(root):
    """Compare regular file paths, executable bits and bytes before injecting tests."""
    files = []
    for directory, dirs, names in os.walk(root):
        dirs[:] = [d for d in dirs if d not in (".git", ".jj")]
        for name in names:
            path = Path(directory) / name
            if path.is_file() and not path.is_symlink():
                files.append((path.relative_to(root).as_posix(), bool(path.stat().st_mode & 0o111),
                              hashlib.sha256(path.read_bytes()).digest()))
    return tuple(sorted(files))


def score(stats, started):
    """One scenario is one task. Only a passing acceptance check earns credit."""
    elapsed = time.monotonic() - started
    stats["wall_seconds"] = round(elapsed, 3)
    stats["missing_expectations"] = stats["lost_edits"]  # compatibility alias
    verified = (stats["tests_pass"] is True and stats.get("converged", True) and
                not any(stats[key] for key in ("agents_failed", "conflicts",
                                                "human_interruptions", "missing_expectations")))
    stats["verified_tasks"] = int(verified)
    stats["verified_tasks_per_hour"] = round(3600 / elapsed, 2) if verified else 0


def verify(root, scenario):
    """Runs `verify` in the final tree. `verify_files` are written only now, so
    agents never see the acceptance checks."""
    command = scenario.get("verify")
    if not command:
        return None
    write_fixture(root, scenario.get("verify_files", {}))
    try:
        return subprocess.run(command, shell=True, cwd=root, capture_output=True,
                              timeout=VERIFY_TIMEOUT_SECONDS).returncode == 0
    except subprocess.TimeoutExpired:
        return False


def agent_command(args, scenario_path, agent, plain=False, settings=None):
    if not args.agent_cmd:
        return [sys.executable, str(HERE / "scripted_agent.py"), str(scenario_path)]
    prompt = (PLAIN_PROMPT if plain else PROMPT).format(
        name=agent["name"], machine=agent["machine"], task=agent["prompt"],
    )
    codex_hooks = codex_hook_flags(args.bin) if settings else []
    return shlex.split(args.agent_cmd.format(
        prompt=shlex.quote(prompt), name=agent["name"], machine=agent["machine"],
        settings=shlex.quote(str(settings or HERE / "empty-settings.json")),
        codex_hooks=" ".join(shlex.quote(flag) for flag in codex_hooks),
    ))


# The protocol as harness hooks: a claiming guard before every write and
# `agent done` when the agent stops. (event, Codex key label, matcher, args)
HOOKS = (
    ("PreToolUse", "pre_tool_use", "Edit|Write|MultiEdit|NotebookEdit", "agent guard --hook --claim"),
    ("Stop", "stop", None, "agent done --hook"),
)
HOOK_TIMEOUT_SECONDS = 300


def hook_command(binary, args):
    return f"{shlex.quote(str(binary))} {args}"


def write_hook_settings(path, binary):
    """Claude Code settings running the protocol hooks."""
    hooks = {}
    for event, _, matcher, args in HOOKS:
        group = {"hooks": [{"type": "command", "command": hook_command(binary, args),
                            "timeout": HOOK_TIMEOUT_SECONDS}]}
        if matcher:
            group["matcher"] = matcher
        hooks[event] = [group]
    path.write_text(json.dumps({"hooks": hooks}), encoding="utf-8")
    return path


def codex_hook_flags(binary):
    """Codex `-c` flags that define the protocol hooks for one session and
    trust exactly them. Codex trusts a hook by the sha256 of its key-sorted
    JSON identity (event label, non-empty matcher, normalized handler), keyed
    `<source>:<event>:<group>:<handler>`; session-flag hooks use the source
    `/<session-flags>/config.toml`. No user config is read or written, and
    personal hooks stay untrusted under `--ignore-user-config`."""
    flags, trusted = [], []
    for event, label, matcher, args in HOOKS:
        command = hook_command(binary, args)
        handler = {"type": "command", "command": command, "timeout": HOOK_TIMEOUT_SECONDS,
                   "async": False}
        identity = {"event_name": label, "hooks": [handler]}
        handler_toml = (f'{{type="command",command={json.dumps(command)},'
                        f'timeout={HOOK_TIMEOUT_SECONDS}}}')
        if matcher:
            identity["matcher"] = matcher
            group_toml = f'{{matcher={json.dumps(matcher)},hooks=[{handler_toml}]}}'
        else:
            group_toml = f'{{hooks=[{handler_toml}]}}'
        flags += ["-c", f"hooks.{event}=[{group_toml}]"]
        canonical = json.dumps(identity, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        digest = "sha256:" + hashlib.sha256(canonical.encode()).hexdigest()
        key = f"/<session-flags>/config.toml:{label}:0:0"
        trusted.append(f"{json.dumps(key)}={{trusted_hash={json.dumps(digest)}}}")
    return flags + ["-c", f"hooks.state={{{','.join(trusted)}}}"]


def cost_from(output):
    """Sum reported cost. Subscription providers can report zero."""
    total = 0.0
    for line in output.splitlines():
        try:
            value = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(value, dict):
            part = value.get("part")
            if value.get("type") == "step_finish" and isinstance(part, dict):
                total += float(part.get("cost") or 0)
            else:
                total += float(value.get("total_cost_usd") or 0)
    return round(total, 4)


# Disjoint usage counters only: OpenAI-style `cached_input_tokens` and
# `reasoning_output_tokens` are already inside `input_tokens`/`output_tokens`.
TOKEN_KEYS = ("input_tokens", "output_tokens", "cache_creation_input_tokens",
              "cache_read_input_tokens")


def tokens_from(output):
    """Sums token counts from a harness's JSON stdout, when it reports them."""
    total = 0
    for line in output.splitlines():
        try:
            value = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(value, dict):
            # OpenCode v2 reports separate counters for each completed step.
            part = value.get("part")
            if value.get("type") == "step_finish" and isinstance(part, dict):
                tokens = part.get("tokens") or {}
                if isinstance(tokens, dict):
                    cache = tokens.get("cache") or {}
                    total += sum(tokens.get(k, 0) for k in ("input", "output", "reasoning"))
                    total += cache.get("read", 0) + cache.get("write", 0)
                continue
            if isinstance(value.get("tokens"), int):
                total += value["tokens"]
            usage = value.get("usage") or {}
            total += sum(usage.get(key, 0) for key in TOKEN_KEYS
                         if isinstance(usage.get(key), int))
    return total


class Machine:
    def __init__(self, binary, tmp, name):
        self.binary = binary
        self.name = name
        self.home = tmp / f"home-{name}"
        self.folder = tmp / f"machine-{name}"
        self.home.mkdir()

    def env(self):
        env = {key: value for key, value in os.environ.items()
               if not key.startswith("FEANORFS_") or key == "FEANORFS_EVAL_STEP_TIMEOUT"}
        # Agents call `feanorfs` by name: resolve it to the binary under test,
        # never an older installed release.
        env.update(FEANORFS_HOME=str(self.home), FEANORFS_EVAL_BIN=str(self.binary),
                   FEANORFS_NO_LAUNCH="1", FEANORFS_CREDENTIAL_STORE="file",
                   PATH=f"{self.binary.parent}{os.pathsep}{env.get('PATH', '')}")
        return env

    def run(self, *args, check=True, stdin=None):
        result = subprocess.run([str(self.binary), *args], cwd=self.folder, env=self.env(),
                                capture_output=True, text=True, input=stdin)
        if check and result.returncode != 0:
            # Never include setup diagnostics with private inputs in reports.
            if stdin is not None:
                raise SystemExit(f"[{self.name}] setup failed ({result.returncode})")
            raise SystemExit(f"[{self.name}] feanorfs {' '.join(args)}: {result.stderr.strip()}")
        return result

    def json(self, *args):
        return json.loads(self.run("--json", *args).stdout)

    def popen(self, *args, log=None):
        """Starts a long-lived child; output goes to `log` files (not pipes)
        so a grandchild that outlives its parent cannot hang the harness."""
        command = [str(self.binary), *args]
        if not log:
            return subprocess.Popen(command, cwd=self.folder, env=self.env(),
                                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        with open(f"{log}.out", "w", encoding="utf-8") as out, \
                open(f"{log}.err", "w", encoding="utf-8") as err:
            return subprocess.Popen(command, cwd=self.folder, env=self.env(), stdout=out, stderr=err)


def stop(process, grace=15):
    """SIGTERM first so `agent run` tears down its child tree, then SIGKILL."""
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=grace)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def check_watchers(watchers):
    """A later one-shot sync cannot prove that continuous sync stayed alive."""
    for name, process in watchers.items():
        code = process.poll()
        if code is not None:
            raise RuntimeError(f"watcher {name} exited early ({code}), "
                               f"use --keep to retain watcher-{name}.err")


def coordinate(machine, stats):
    """One pass of the product's automatic coordinator acting for `human`:
    it accepts scope that overlaps no live scope and lets overlap wait."""
    result = machine.run("--json", "agent", "coordinate", check=False)
    if result.returncode == 0:
        stats["coordinator_decisions"] += len(json.loads(result.stdout)["accepted"])


def run_feanorfs(args, scenario, scenario_path, tmp, stats):
    stats.update(human_interruptions=0, coordinator_decisions=0, conflicts=0,
                 guard_blocks=0, tokens=0, agents_failed=0)
    started = time.monotonic()
    origin = tmp / "origin"
    if args.dogfood:
        dogfood.validate(scenario)
        stats["untracked_excluded"] = dogfood.copy_source(HERE.parent, origin, args.include)
        baseline = tree_digest(origin)
        missing = set(scenario.get("requires", [])) - {row[0] for row in baseline}
        if missing:
            raise ValueError(f"source files missing before launch, review --include: {sorted(missing)}")
        stats["source_files"] = len(baseline)
    else:
        write_fixture(origin, scenario["files"])
        git(origin, "init", "-q", "-b", "main")
        git(origin, "add", "-A")
        git(origin, "commit", "-q", "-m", "fixture")

    hub_home = tmp / "hub-home"
    hub_home.mkdir()
    hub = None
    processes, watchers = [], {}
    try:
        with HUB_START:
            port = free_port()
            hub = subprocess.Popen(
                [str(args.bin), "serve", "--allow-http", "--bind", "127.0.0.1",
                 "--port", str(port), "--data-dir", str(tmp / "hub-data")],
                env={**{k: v for k, v in os.environ.items() if not k.startswith("FEANORFS_")},
                     "FEANORFS_HOME": str(hub_home),
                     "FEANORFS_CREDENTIAL_STORE": "file", "FEANORFS_NO_LAUNCH": "1"},
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
            wait_port(port, hub)
        # Synthetic loopback workspace. Keep keys out of process arguments.
        invite = "fnr1-" + json.dumps({
            "server_url": f"http://127.0.0.1:{port}", "workspace_id": "eval",
            "server_token": (tmp / "hub-data/auth-token").read_text(encoding="utf-8").strip(),
            "encryption_key": secrets.token_hex(32), "ignore_policy": "",
        }).encode().hex()
        names = sorted({agent["machine"] for agent in scenario["agents"]})
        stats.update(agents=len(scenario["agents"]), machines=len(names))
        machines = {name: Machine(args.bin, tmp, name) for name in names}
        for machine in machines.values():
            if not args.dogfood:
                git(tmp, "clone", "-q", str(origin), str(machine.folder))
            elif machine.name == names[0]:
                shutil.copytree(origin, machine.folder)
            else:
                machine.folder.mkdir()
            machine.run("start", "--no-watch", "--accept-join", "--invite-stdin",
                        stdin=invite + "\n")
            if args.dogfood and tree_digest(machine.folder) != baseline:
                raise ValueError(f"{machine.name} did not receive the exact source tree")
        for machine in machines.values():
            watchers[machine.name] = machine.popen("sync", log=tmp / f"watcher-{machine.name}")
        stats["setup_seconds"] = round(time.monotonic() - started, 3)
        for agent in scenario["agents"]:
            machine = machines[agent["machine"]]
            settings = write_hook_settings(tmp / "hooks.json", args.bin) if args.hooks else None
            if args.opencode:
                command = dogfood.opencode_command(tmp, args.opencode, agent)
            else:
                command = agent_command(args, scenario_path, agent, plain=args.hooks, settings=settings)
            log = tmp / f"agent-{agent['name']}"
            # With --json the controller owns stdout. The child's JSONL goes to stderr.
            prefix = ["--json"] if args.opencode else []
            processes.append((agent, log, machine.popen(
                *prefix, "agent", "run", agent["name"], "--", *command, log=log)))

        coordinator = machines[names[0]]
        deadline = time.monotonic() + args.timeout
        while any(p.poll() is None for _, _, p in processes) and time.monotonic() < deadline:
            check_watchers(watchers)
            coordinate(coordinator, stats)
            time.sleep(POLL_SECONDS)
        for agent, log, process in processes:
            stop(process)
            out = Path(f"{log}.out").read_text(encoding="utf-8")
            err = Path(f"{log}.err").read_text(encoding="utf-8")
            if args.opencode:
                report = json.loads(out) if out.strip() else {}
                claims = dogfood.completed_claims(report)
                stats.setdefault("completed_claims", {})[agent["name"]] = claims
                if process.returncode == 0 and not claims:
                    stats["agents_failed"] += 1
                out, err = err, "OpenCode diagnostics retained in the private run directory"
            stats["tokens"] += tokens_from(out)
            stats["cost_usd"] = round(stats.get("cost_usd", 0) + cost_from(out), 4)
            for line in out.splitlines():
                if line.startswith("{") and '"guard_blocks"' in line:
                    stats["guard_blocks"] += json.loads(line)["guard_blocks"]
            if process.returncode != 0:
                stats["agents_failed"] += 1
                view = machines[agent["machine"]].run(
                    "--json", "agent", "next", "--for", agent["name"], check=False)
                print(f"[{scenario['name']}/{agent['name']}] exit {process.returncode}: "
                      f"{err.strip()[-400:]}\n"
                      f"  next: {view.stdout.strip()[:1500]} {view.stderr.strip()[:300]}",
                      file=sys.stderr)
        check_watchers(watchers)
        for watcher in watchers.values():
            stop(watcher)
        settling = time.monotonic()
        for _ in range(2):
            for machine in machines.values():
                machine.run("sync", "--no-watch")
        stats["settle_seconds"] = round(time.monotonic() - settling, 3)
        stats["converged"] = len({tree_digest(m.folder) for m in machines.values()}) == 1
        stats["conflicts"] = sum(len(m.json("conflicts")) for m in machines.values())
        stats["human_interruptions"] += stats["conflicts"]
        final = machines[names[0]].folder
        stats["lost_edits"] = lost_edits(final, scenario)
        if args.dogfood:
            changed = dogfood.changed_paths(baseline, tree_digest(final))
            expected = set(scenario.get("expect", {})) | set(scenario.get("expect_absent", {}))
            stats["changed_paths"] = sorted(changed)
            stats["unexpected_changes"] = sorted(changed - expected)
            stats["unchanged_targets"] = sorted(expected - changed)
            stats["verified_snapshot"] = None
            if (changed == expected and stats["converged"] and not stats["agents_failed"]
                    and not stats["lost_edits"] and not stats["conflicts"]):
                stats["verified_snapshot"] = dogfood.verify_snapshot(
                    coordinator, scenario["verify_argv"], args.timeout)
            stats["tests_pass"] = bool(stats["verified_snapshot"])
        else:
            stats["tests_pass"] = verify(final, scenario)
    finally:
        for _, _, process in processes:
            stop(process)
        for watcher in watchers.values():
            stop(watcher)
        if hub:
            stop(hub)
    score(stats, started)


def run_plain_agent(args, scenario_path, agent, path, log):
    """Runs one real agent in its Git worktree. Returns whether it succeeded;
    its output is kept even when it runs out of time."""
    with open(f"{log}.out", "w", encoding="utf-8") as out, \
            open(f"{log}.err", "w", encoding="utf-8") as err:
        try:
            return subprocess.run(agent_command(args, scenario_path, agent, plain=True), cwd=path,
                                  stdout=out, stderr=err, timeout=args.timeout).returncode == 0
        except subprocess.TimeoutExpired:
            return False


def charge(stats, log):
    """Adds the tokens and cost one agent reported in its output."""
    out = Path(f"{log}.out").read_text(encoding="utf-8")
    stats["tokens"] += tokens_from(out)
    stats["cost_usd"] = round(stats.get("cost_usd", 0) + cost_from(out), 4)


def has_conflict_markers(path):
    return path.is_file() and any(
        line.startswith(("<<<<<<< ", ">>>>>>> "))
        for line in path.read_text(encoding="utf-8", errors="replace").splitlines())


def resolve_conflict(args, scenario_path, repo, agent, merged, log, stats):
    """Has an agent finish the merge of `agent`'s branch that just stopped in
    `repo`. Returns whether nothing is left for a person: the resolver
    succeeded and no conflict marker remains. Whether it kept every edit is for
    `lost_edits` and `verify` to say.

    The scripted resolver makes the branch's edits again on top of what is
    already merged, choosing among `first_of` as a later turn does. It proves
    the harness, not that a model can resolve the conflict."""
    paths = git(repo, "diff", "--name-only", "--diff-filter=U", "-z").split("\0")[:-1]
    if args.agent_cmd:
        task = RESOLVE_TASK.format(paths=", ".join(paths), task=agent["prompt"],
                                   merged="\n".join(f"- {other['prompt']}" for other in merged))
        resolver = {**agent, "name": f"resolve-{agent['name']}", "prompt": task}
        passed = run_plain_agent(args, scenario_path, resolver, repo, log)
        charge(stats, log)
        if not passed:
            stats["agents_failed"] += 1
            return False
    else:
        git(repo, "read-tree", "--reset", "-u", "HEAD")  # keeps the merge open
        for edit in agent["edits"]:
            apply_edit(edit, repo)
    return not any(has_conflict_markers(repo / path) for path in paths)


def run_worktrees(args, scenario, scenario_path, tmp, stats):
    stats.update(human_interruptions=0, conflicts=0, tokens=0, agents_failed=0,
                 aborted_merges=0)
    started = time.monotonic()
    repo = tmp / "repo"
    write_fixture(repo, scenario["files"])
    git(repo, "init", "-q", "-b", "main")
    git(repo, "add", "-A")
    git(repo, "commit", "-q", "-m", "fixture")
    # Real agents that run tests leave bytecode behind; committing it would
    # charge Git with conflicts no real repository has.
    (repo / ".git/info/exclude").write_text("__pycache__/\n", encoding="utf-8")
    worktrees = {}
    for agent in scenario["agents"]:
        path = tmp / f"wt-{agent['name']}"
        git(repo, "worktree", "add", "-q", "-b", agent["name"], str(path))
        worktrees[agent["name"]] = path
    if args.agent_cmd:
        # Side by side, as in feanorfs mode, so wall times compare.
        logs = [tmp / f"agent-{agent['name']}" for agent in scenario["agents"]]
        with ThreadPoolExecutor(len(logs)) as pool:
            passed = list(pool.map(
                lambda agent, log: run_plain_agent(
                    args, scenario_path, agent, worktrees[agent["name"]], log),
                scenario["agents"], logs))
        stats["agents_failed"] = passed.count(False)
        for log in logs:
            charge(stats, log)
    for agent in scenario["agents"]:
        path = worktrees[agent["name"]]
        if not args.agent_cmd:
            for edit in agent["edits"]:
                apply_edit(edit, path)
        git(path, "add", "-A")
        git(path, "commit", "-q", "--allow-empty", "-m", agent["name"])
    merged = []
    for agent in scenario["agents"]:
        try:
            git(repo, "merge", "-q", "--no-edit", agent["name"])
        except subprocess.CalledProcessError:
            stats["conflicts"] += 1
            if stats["mode"] == "worktrees-resolve" and resolve_conflict(
                    args, scenario_path, repo, agent, merged,
                    tmp / f"agent-resolve-{agent['name']}", stats):
                git(repo, "add", "-A")
                # A resolver may have committed although told not to.
                git(repo, "commit", "-q", "--allow-empty", "-m", f"merge {agent['name']}")
            else:
                stats["human_interruptions"] += 1
                stats["aborted_merges"] += 1
                # Not `merge --abort`: it refuses when a resolver edited more.
                git(repo, "reset", "-q", "--hard")
                git(repo, "clean", "-fdq")
                continue
        merged.append(agent)
    stats["lost_edits"] = lost_edits(repo, scenario)
    stats["tests_pass"] = verify(repo, scenario)
    score(stats, started)


def is_clean(result, scenario, scripted):
    """The gate. The worktree baselines are a comparison: their conflicts and
    lost edits are the measurement, but the scripted resolver is known to finish
    every merge, so there a miss is a harness bug. FeanorFS runs must be clean,
    except that a `semantic_conflict` scenario breaks its tests by design:
    FeanorFS never reads content, so fixed scripted edits must fail them."""
    if result["agents_failed"] or "error" in result:
        return False
    if result["mode"] == "worktrees-resolve" and scripted:
        return result["human_interruptions"] == 0 and result["lost_edits"] == 0
    if result["mode"] != "feanorfs":
        return True
    if scenario.get("semantic_conflict"):
        tests_ok = not scripted or result["tests_pass"] is False
    else:
        tests_ok = result["tests_pass"] is not False
    return (tests_ok and result["lost_edits"] == 0 and result["conflicts"] == 0
            and result["converged"])


def spread(values):
    if not values:
        return "-"
    return f"{statistics.median(values):g} ({min(values):g}..{max(values):g})"


def summarise(results):
    """One row per scenario and mode; counts are numbers of runs. A run the
    harness could not finish has no final tree to judge: it counts only under
    `errors`, and `runs` shows how many were judged."""
    rows = {}
    for result in results:
        rows.setdefault((result["scenario"], result["mode"]), []).append(result)
    lines = ["| scenario | mode | runs | errors | missing expectations | conflicts | failed tests "
             "| failed agents | wall s | tokens | cost USD | verified tasks/h |", "|---" * 12 + "|"]
    for (name, mode), every in rows.items():
        runs = [r for r in every if "error" not in r]
        lines.append("| " + " | ".join(str(cell) for cell in (
            name, mode, len(runs), len(every) - len(runs),
            sum(r["lost_edits"] > 0 for r in runs),
            sum(r["conflicts"] > 0 for r in runs),
            sum(r["tests_pass"] is False for r in runs),
            sum(r["agents_failed"] > 0 for r in runs),
            spread([r["wall_seconds"] for r in runs]),
            spread([r["tokens"] for r in runs]),
            spread([r.get("cost_usd", 0) for r in every]),
            round(3600 * sum(r["verified_tasks"] for r in runs) /
                  sum(r["wall_seconds"] for r in runs), 2) if runs else "-",
        )) + " |")
    return "\n".join(lines)


def positive(text):
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return value


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("scenarios", type=Path, nargs="+", metavar="scenario",
                        help="scenario file, or a directory of *.json")
    parser.add_argument("--bin", type=Path, default=HERE.parent / "target/debug/feanorfs")
    parser.add_argument("--mode", choices=MODES, action="append",
                        help="run only this mode; repeat for more (default: all)")
    harness = parser.add_mutually_exclusive_group()
    harness.add_argument("--agent-cmd", help="real agent command template; default: scripted")
    harness.add_argument("--opencode", metavar="MODEL",
                         help="run OpenCode v2 with per-agent file permissions in --dogfood")
    parser.add_argument("--repeat", type=positive, default=1, help="runs per scenario and mode")
    parser.add_argument("--jobs", type=positive, default=1,
                        help="runs side by side; compare wall times only with 1")
    parser.add_argument("--max-cost-usd", type=float,
                        help="start no further real-agent run once reported cost reaches this")
    parser.add_argument("--timeout", type=float, default=300)
    parser.add_argument("--hooks", action="store_true",
                        help="real agents get claim/done hooks and the bare task prompt")
    parser.add_argument("--keep", action="store_true", help="keep the temporary directory")
    parser.add_argument("--dogfood", action="store_true",
                        help="use this checkout in isolated FeanorFS mirrors, verify and keep for review")
    parser.add_argument("--include", action="extend", nargs="+", default=[], metavar="PATH",
                        help="include additional non-ignored source files in --dogfood")
    args = parser.parse_args()
    if args.opencode and (not args.dogfood or args.hooks):
        parser.error("--opencode needs --dogfood without --hooks")
    if args.dogfood:
        if args.mode and set(args.mode) != {"feanorfs"}:
            parser.error("--dogfood requires only --mode feanorfs")
        args.mode, args.keep = ["feanorfs"], True
    elif args.include:
        parser.error("--include needs --dogfood")
    args.bin = args.bin.resolve()
    paths = [path for given in args.scenarios
             for path in (sorted(given.glob("*.json")) if given.is_dir() else [given])]
    if not paths:
        parser.error("no scenario files found")
    scenarios = [(path.resolve(), json.loads(path.read_text(encoding="utf-8"))) for path in paths]
    modes = args.mode or MODES
    runs = [(repeat, path, scenario, mode) for repeat in range(1, args.repeat + 1)
            for path, scenario in scenarios for mode in modes]
    spent, spent_lock = [0.0], threading.Lock()

    def one(run):
        repeat, path, scenario, mode = run
        if (args.agent_cmd or args.opencode) and args.max_cost_usd is not None and spent[0] >= args.max_cost_usd:
            return run, None
        tmp = Path(tempfile.mkdtemp(prefix=f"feanorfs-eval-{mode}-")).resolve()
        result = {"mode": mode}
        try:
            runner = run_feanorfs if mode == "feanorfs" else run_worktrees
            runner(args, scenario, path, tmp, result)
        except (Exception, SystemExit) as error:  # one broken run must not lose the others
            result["error"] = f"{type(error).__name__}: {error}"[:600]
        finally:
            if args.keep:
                print(f"kept {tmp}", file=sys.stderr)
            else:
                shutil.rmtree(tmp, ignore_errors=True)
        with spent_lock:
            spent[0] += result.get("cost_usd", 0)
        result["scenario"] = scenario["name"]
        if args.repeat > 1:
            result["repeat"] = repeat
        return run, result

    results, skipped, clean = [], [], True
    with ThreadPoolExecutor(args.jobs) as pool:
        for (repeat, _, scenario, mode), result in pool.map(one, runs):
            if result is None:
                skipped.append(f"{scenario['name']}/{mode} #{repeat}")
                continue
            results.append(result)
            clean &= is_clean(result, scenario, not (args.agent_cmd or args.opencode))
            print(json.dumps(result), flush=True)
    if len(scenarios) > 1 or args.repeat > 1:
        print(summarise(results), file=sys.stderr)
    if skipped:
        print(f"cost limit ${args.max_cost_usd:g} reached (reported ${spent[0]:.2f}); "
              f"{len(skipped)} of {len(runs)} runs not run: {', '.join(skipped)}", file=sys.stderr)
    return 0 if clean and not skipped else 1


if __name__ == "__main__":
    sys.exit(main())
