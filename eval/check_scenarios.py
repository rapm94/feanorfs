#!/usr/bin/env python3
"""Offline proof that the scenarios can tell right from wrong; no FeanorFS.

For every scenario:

* agents taking turns, in every order, keep every edit and pass ``verify``
  (``semantic_conflict`` scenarios keep every edit and fail it);
* dropping any one agent, or any one edit, is caught by ``expect`` or
  ``verify``.

It also proves that ``worktrees-resolve`` tells a finished merge from one its
resolver left with conflict markers or gave up on. This file then stands in for
the ``--agent-cmd`` harness, so no model runs.
"""

import itertools
import json
import shlex
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace

from run import has_conflict_markers, lost_edits, run_worktrees, verify, write_fixture
from scripted_agent import apply_edit

HERE = Path(__file__).resolve().parent


def outcome(scenario, edits, dependents_may_fail=False):
    """(lost edits, tests pass) after applying `edits` in order to the fixture."""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        write_fixture(root, scenario["files"])
        for edit in edits:
            try:
                apply_edit(edit, root)
            except ValueError:
                # Only an edit that needed the dropped one may be left out.
                if not dependents_may_fail:
                    raise
        return lost_edits(root, scenario), verify(root, scenario)


def flatten(agents):
    return [edit for agent in agents for edit in agent["edits"]]


def problems(scenario):
    files, agents = scenario["files"], scenario["agents"]
    semantic = bool(scenario.get("semantic_conflict"))
    for key, present in (("expect", False), ("expect_absent", True)):
        for rel, needles in scenario.get(key, {}).items():
            for needle in needles:
                if (needle in files.get(rel, "")) is not present:
                    yield f"{key} {needle!r} proves nothing: check the fixture {rel}"

    def names(order):
        return ", ".join(agent["name"] for agent in order)

    def caught(lost, passed):
        # A semantic scenario fails its tests anyway, so only `expect` counts.
        return lost > 0 or (not semantic and passed is False)

    for order in itertools.permutations(agents):
        lost, passed = outcome(scenario, flatten(order))
        if lost or passed is not (not semantic):
            yield f"turns [{names(order)}]: lost={lost} tests_pass={passed}"
        for index, dropped in enumerate(flatten(order)):
            rest = flatten(order)
            del rest[index]
            if not caught(*outcome(scenario, rest, dependents_may_fail=True)):
                yield f"turns [{names(order)}]: dropping {json.dumps(dropped)[:80]} goes unnoticed"
    for agent in agents:
        others = [other for other in agents if other is not agent]
        for order in itertools.permutations(others):
            if not caught(*outcome(scenario, flatten(order))):
                yield f"dropping agent {agent['name']} goes unnoticed [{names(order)}]"


# What a resolver does -> how `overlap`, whose second merge conflicts, must end.
RESOLVERS = {
    "keep-both": {"human_interruptions": 0, "lost_edits": 0, "tests_pass": True, "agents_failed": 0},
    "leave-markers": {"human_interruptions": 1, "lost_edits": 1, "tests_pass": False, "agents_failed": 0},
    "crash": {"human_interruptions": 1, "lost_edits": 1, "tests_pass": False, "agents_failed": 1},
}


def act_as_agent(behaviour, scenario_path, name):
    """The stand-in harness: makes its scripted edits, or resolves a merge."""
    print(json.dumps({"tokens": 10, "total_cost_usd": 0.01}))
    if not name.startswith("resolve-"):
        scenario = json.loads(Path(scenario_path).read_text(encoding="utf-8"))
        for edit in next(a for a in scenario["agents"] if a["name"] == name)["edits"]:
            apply_edit(edit)
        return 0
    conflicted = [path for path in Path(".").rglob("*.py") if has_conflict_markers(path)]
    # Work outside the conflict must not stop the harness from dropping the merge.
    Path("src/__init__.py").write_text("touched = True\n", encoding="utf-8")
    Path("scratch.txt").write_text("left behind\n", encoding="utf-8")
    if behaviour == "keep-both":
        for path in conflicted:
            lines = path.read_text(encoding="utf-8").splitlines(keepends=True)
            path.write_text("".join(line for line in lines if not line.startswith(
                ("<<<<<<< ", "=======", ">>>>>>> "))), encoding="utf-8")
    return 0 if conflicted and behaviour != "crash" else 1


def resolver_problems():
    path = HERE / "scenarios/overlap.json"
    scenario = json.loads(path.read_text(encoding="utf-8"))
    for behaviour, wanted in RESOLVERS.items():
        command = shlex.join([sys.executable, str(Path(__file__).resolve()),
                              "--as-agent", behaviour, str(path)]) + " {name}"
        stats = {"mode": "worktrees-resolve"}
        with tempfile.TemporaryDirectory() as tmp:
            run_worktrees(SimpleNamespace(agent_cmd=command, timeout=60), scenario, path,
                          Path(tmp).resolve(), stats)
            scratch = (Path(tmp) / "repo/scratch.txt").exists()
        # Two agents and one resolver report usage, whatever the outcome.
        wanted = {**wanted, "conflicts": 1, "tokens": 30, "cost_usd": 0.03}
        got = {key: stats.get(key) for key in wanted}
        if got != wanted:
            yield f"{behaviour}: got {got}, wanted {wanted}"
        if scratch is not (behaviour == "keep-both"):
            yield f"{behaviour}: an unfinished merge must leave nothing behind"


def main():
    if sys.argv[1:2] == ["--as-agent"]:
        return act_as_agent(*sys.argv[2:])
    paths = [Path(arg) for arg in sys.argv[1:]] or sorted((HERE / "scenarios").glob("*.json"))
    failed = 0
    for path in paths:
        scenario = json.loads(path.read_text(encoding="utf-8"))
        try:
            found = list(problems(scenario))
        except ValueError as error:
            found = [str(error)]
        failed += bool(found)
        edits = len(flatten(scenario["agents"]))
        print(f"{'FAIL' if found else 'ok'} {scenario['name']}: {len(scenario['agents'])} agents, "
              f"{edits} edits", *found, sep="\n  ")
    found = list(resolver_problems())
    failed += bool(found)
    print(f"{'FAIL' if found else 'ok'} worktrees-resolve: {len(RESOLVERS)} resolvers",
          *found, sep="\n  ")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
