#!/usr/bin/env python3
"""Offline proof that the scenarios can tell right from wrong; no FeanorFS.

For every scenario:

* agents taking turns, in every order, keep every edit and pass ``verify``
  (``semantic_conflict`` scenarios keep every edit and fail it);
* dropping any one agent, or any one edit, is caught by ``expect`` or
  ``verify``.
"""

import itertools
import json
import sys
import tempfile
from pathlib import Path

from run import lost_edits, verify, write_fixture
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


def main():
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
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
