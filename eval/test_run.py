"""Small regressions for the evaluator's scoring and crossover cases."""

import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import Mock, patch

import dogfood
import scripted_agent
from run import (check_watchers, cost_from, is_clean, lost_edits, score, tokens_from,
                 tree_digest, verify, write_fixture)
from scale import scenario


class EvaluationTests(unittest.TestCase):
    def test_one_shot_settling_cannot_hide_a_stopped_watcher(self):
        watcher = Mock()
        watcher.poll.return_value = None
        check_watchers({"left": watcher})
        for code in [0, 1, -9]:
            stopped = Mock()
            stopped.poll.return_value = code
            with self.assertRaisesRegex(RuntimeError, "watcher right exited early") as error:
                check_watchers({"left": watcher, "right": stopped})
            self.assertIn(f"({code})", str(error.exception))
            self.assertFalse(is_clean(self.score(error=str(error.exception)), {}, True))

    def test_opencode_uses_existing_account_and_limits_the_edit_scope(self):
        agent = {"name": "dev", "prompt": "Add a test", "scope": ["src/mode_tests.py"],
                 "check_commands": ["cd src", "python3 -B mode_tests.py"]}
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            cmd = dogfood.opencode_command(path, "provider/model", agent)
            self.assertFalse(any(s.startswith(("OPENCODE_DB=", "XDG_DATA_HOME=")) for s in cmd))
            self.assertIn("--standalone", cmd)
            self.assertIn("feanorfs agent claim src/mode_tests.py", cmd[-1])
            config = json.loads((path / "config-dev/opencode/opencode.json").read_text())
            rules = config["permissions"]
            self.assertEqual(rules[0], {"action": "*", "resource": "*", "effect": "deny"})
            self.assertEqual([r["resource"] for r in rules if r["action"] == "edit"], agent["scope"])
            for name in ["../elsewhere", "/elsewhere", "src/**", "a;echo"]:
                with self.assertRaises(ValueError):
                    dogfood.opencode_command(path, "m", {**agent, "scope": [name]})

    def test_opencode_needs_confirmed_claim_completion(self):
        report = {"outcome": "completed", "settled": True, "completed_claims": 1}
        self.assertEqual(dogfood.completed_claims(report), 1)
        for invalid in [{"outcome": "pending"}, {"settled": False}, {"completed_claims": 0}]:
            self.assertEqual(dogfood.completed_claims({**report, **invalid}), 0)

    def test_opencode_step_usage_ignores_start_and_counts_each_component_once(self):
        part = {"tokens": {"input": 20, "output": 4, "reasoning": 3,
                           "cache": {"read": 100, "write": 2}}, "cost": 0.013}
        output = "\n".join(json.dumps({"type": event, "part": part})
                           for event in ("step_start", "step_finish", "step_finish"))
        self.assertEqual(tokens_from(output), 258)
        self.assertEqual(cost_from(output), 0.026)

    @unittest.skipUnless(os.open in os.supports_dir_fd and hasattr(os, "O_NOFOLLOW"),
                         "requires descriptor-relative opens")
    def test_source_transfer_includes_dirty_files_and_selected_extras(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "repo"
            target = Path(tmp) / "origin"
            write_fixture(root, {"a/tool": "original", ".gitignore": "private\n", "gone": "old"})
            subprocess.run(["git", "init", "-q"], cwd=root, check=True)
            subprocess.run(["git", "add", "."], cwd=root, check=True)
            write_fixture(root, {"a/tool": "changed", "new": "selected", "other": "local",
                                 "private": "ignored"})
            (root / "a/tool").chmod(0o755)
            (root / "gone").unlink()
            self.assertEqual(dogfood.copy_source(root, target, ["new"]), 1)
            self.assertEqual([(p, x) for p, x, _ in tree_digest(target)],
                             [(".gitignore", False), ("a/tool", True), ("new", False)])
            self.assertEqual((target / "a/tool").read_text(), "changed")
            with self.assertRaises(ValueError):
                dogfood.copy_source(root, Path(tmp) / "ignored", ["private"])
            (root / "a").rename(root / "hidden")
            (root / "a").symlink_to(root / "hidden")
            with self.assertRaises(OSError):
                dogfood.copy_source(root, Path(tmp) / "linked", [])

    def test_dogfood_needs_an_independent_receiver_and_pinned_check(self):
        scenario = {"agents": [{"name": "a", "machine": "one"}, {"name": "b", "machine": "two"}],
                    "expect": {"result": ["done"]}, "verify_argv": ["check"]}
        dogfood.validate(scenario)
        for invalid in [{"agents": scenario["agents"][:1]}, {"verify_argv": "check"},
                        {"expect": {"../outside": []}}, {"verify_files": {"x": "text"}}]:
            with self.assertRaises(ValueError):
                dogfood.validate({**scenario, **invalid})
        with patch("dogfood.subprocess.run") as run:
            machine = Mock()
            run.return_value.returncode = 0
            snapshot = "a" * 64
            report = dict(outcome="verified", settled=True, settled_snapshot=snapshot,
                          inspected_snapshot=snapshot, child_exit=0, attention=None)
            run.return_value.stdout = json.dumps(report)
            self.assertEqual(dogfood.verify_snapshot(machine, ["check"], 5), snapshot)
            run.return_value.stdout = json.dumps({**report, "settled_snapshot": "b" * 64})
            self.assertEqual(dogfood.verify_snapshot(machine, ["check"], 5), snapshot)
            for bad in [{"outcome": "completed"}, {"settled": False}, {"child_exit": 1},
                        {"inspected_snapshot": "malformed"}, {"attention": "unresolved"},
                        {"settled_snapshot": "abc", "inspected_snapshot": "abc"},
                        {"inspected_snapshot": None}, {"child_exit": None}]:
                with self.subTest(bad=bad):
                    run.return_value.stdout = json.dumps({**report, **bad})
                    self.assertIsNone(dogfood.verify_snapshot(machine, ["check"], 5))

    def score(self, **overrides):
        stats = {"mode": "feanorfs", "tests_pass": True, "converged": True,
                 "agents_failed": 0, "conflicts": 0, "human_interruptions": 0,
                 "lost_edits": 0, **overrides}
        with patch("run.time.monotonic", return_value=40.0):
            score(stats, 10.0)
        return stats

    def test_only_checked_unassisted_tasks_count(self):
        self.assertEqual(self.score()["verified_tasks_per_hour"], 120.0)
        for key in ["agents_failed", "conflicts", "human_interruptions", "lost_edits"]:
            self.assertEqual(self.score(**{key: 1})["verified_tasks"], 0)
        for result in [None, False]:
            self.assertEqual(self.score(tests_pass=result)["verified_tasks"], 0)
        divergent = self.score(converged=False)
        self.assertFalse(is_clean(divergent, {}, True))
        self.assertEqual(divergent["verified_tasks"], 0)
        mismatch = self.score(tests_pass=False)
        self.assertTrue(is_clean(mismatch, {"semantic_conflict": True}, True))
        self.assertEqual(mismatch["verified_tasks_per_hour"], 0)

    def test_aborted_merge_is_a_comparison_and_earns_no_credit(self):
        stats = self.score(mode="worktrees", conflicts=1, aborted_merges=1, lost_edits=2)
        self.assertEqual(stats["missing_expectations"], 2)
        self.assertTrue(is_clean(stats, {}, True))
        self.assertEqual(stats["verified_tasks"], 0)

    def test_convergence_checks_unexpected_files_and_content(self):
        with tempfile.TemporaryDirectory() as first, tempfile.TemporaryDirectory() as second:
            a, b = Path(first), Path(second)
            for root in (a, b):
                write_fixture(root, {"a": "x"})
            write_fixture(a, {".git/HEAD": "ignored"})
            self.assertEqual(tree_digest(a), tree_digest(b))
            write_fixture(b, {"a": "y"})
            self.assertNotEqual(tree_digest(a), tree_digest(b))
            write_fixture(b, {"a": "x", "extra": ""})
            self.assertNotEqual(tree_digest(a), tree_digest(b))

    def test_successful_guard_rechecks_the_choice_after_waiting(self):
        for changed_path in [False, True]:
            with self.subTest(changed_path=changed_path), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                dependency = root / "pricing"
                old = root / "invoice"
                target = root / "receipt" if changed_path else old
                edit = {"first_of": [
                    {"path": str(target), "write": "new call",
                     "when": {str(dependency): "renamed"}},
                    {"path": str(old), "write": "old call"},
                ]}
                fixture = {"agents": [{"name": "worker", "scope": [], "edits": [edit]}]}
                path = root / "scenario.json"
                path.write_text(json.dumps(fixture))
                guarded = []

                def guard(*args, **kwargs):
                    guarded.append(args[-1])
                    dependency.write_text("renamed")
                    return subprocess.CompletedProcess(args, 0)

                with patch.dict("os.environ", {"FEANORFS_AGENT": "worker"}), \
                        patch("sys.argv", ["scripted_agent.py", str(path)]), \
                        patch("scripted_agent.ff", side_effect=guard), \
                        patch("scripted_agent.finish"), patch("builtins.print"):
                    scripted_agent.main()
                self.assertEqual(guarded, [str(old)] + ([str(target)] if changed_path else []))
                self.assertEqual(target.read_text(), "new call")

    def test_guard_error_stops_before_writing(self):
        fixture = {"agents": [{"name": "worker", "scope": [],
                               "edits": [{"path": "file", "write": "x"}]}]}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "scenario.json"
            path.write_text(json.dumps(fixture))
            with patch.dict("os.environ", {"FEANORFS_AGENT": "worker"}), \
                    patch("sys.argv", ["scripted_agent.py", str(path)]), \
                    patch("scripted_agent.ff", return_value=subprocess.CompletedProcess(
                        ["guard"], 1, stderr="unavailable")), \
                    patch("scripted_agent.apply_edit") as write:
                with self.assertRaisesRegex(SystemExit, "guard failed"):
                    scripted_agent.main()
                write.assert_not_called()

    def test_scale_requires_every_worker_and_exact_content(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            fixture = scenario(32)
            outputs = {key: values[0] for key, values in fixture["expect"].items()}
            self.assertEqual(len(outputs), 32)
            write_fixture(root, outputs)
            self.assertTrue(verify(root, fixture))
            name = next(iter(outputs))
            write_fixture(root, {name: outputs[name] + "unexpected"})
            self.assertEqual(lost_edits(root, fixture), 0)
            self.assertFalse(verify(root, fixture))
