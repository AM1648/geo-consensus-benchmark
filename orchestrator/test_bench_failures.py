import time
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from orchestrator.bench import AttemptFailure, inject, process_problem, run_with_attempt_budget


def state(code=0, running=False, oom=False):
    return {"Running": running, "Status": "running" if running else "exited",
            "ExitCode": code, "OOMKilled": oom, "Error": ""}


class ProcessFailureTests(unittest.TestCase):
    def test_wpaxos_capture_samples_before_restart_and_releases_catchup_afterward(self):
        with TemporaryDirectory() as tmp:
            directory = Path(tmp)
            (directory / "sync").mkdir()
            reference = directory / "sync/wpaxos-reference"
            compose = Mock(directory=directory)
            compose.progress.return_value = [{"node": 1, "mono": time.monotonic_ns(), "commit": 4}]
            compose.side_effect = lambda *args: self.assertFalse(reference.exists())
            plan = SimpleNamespace(kind="node-crash", fault={"node": 0}, wpaxos=True, paxos=False,
                                   timeline={"inject": 0, "heal": 0},
                                   members=[{"id": 0}, {"id": 1}])
            with patch("orchestrator.bench.wpaxos_frontier", return_value=({1: {}}, {"0": [1, 6]})) as capture:
                event, _, _ = inject(compose, plan, 0, Mock(), set())
            capture.assert_called_once_with(directory, plan.members, {0})
            compose.assert_any_call("start", "node-0")
            self.assertEqual(reference.read_text(), "0 6\n")
            self.assertEqual(event["referenceDecidedSlots"], {"0": [1, 6]})

    def test_known_process_exit_is_distinct_from_unavailability(self):
        healthy = {"node-0": state(running=True), "client-0": state()}
        self.assertIsNone(process_problem(healthy, {"node-0"}, clients_finished=True))
        self.assertEqual(process_problem(dict(healthy, **{"node-0": state(1)}),
                                         {"node-0"}, clients_finished=True)[0], "PROTOCOL_FAILED")

    def test_deliberate_kill_is_expected_but_oom_and_unexplained_signals_are_ambiguous(self):
        self.assertIsNone(process_problem({"node-0": state(137)}, {"node-0"}, {"node-0"}))
        for observed in (state(137), state(137, oom=True), state(1)):
            with self.subTest(observed=observed):
                expected = {"node-0"} if observed["OOMKilled"] else set()
                self.assertEqual(process_problem({"node-0": observed}, set(), expected)[0], "AMBIGUOUS")

    def test_leader_fault_without_a_unique_target_retains_evidence(self):
        with TemporaryDirectory() as tmp:
            compose = Mock(directory=Path(tmp))
            compose.progress.return_value = []
            plan = SimpleNamespace(kind="leader-crash", timeline={"inject": 0},
                                   members=[{"id": 0}], paxos=False, wpaxos=False)
            with self.assertRaises(AttemptFailure) as outcome:
                inject(compose, plan, 0, Mock(), set())
            self.assertEqual(outcome.exception.status, "FAULT_NOT_EXECUTABLE")
            self.assertTrue((compose.directory / "fault.json").is_file())
            compose.assert_not_called()

    def test_protocol_and_ambiguous_failures_are_not_retried(self):
        from unittest.mock import patch
        for status in ("PROTOCOL_FAILED", "AMBIGUOUS"):
            with self.subTest(status=status), patch("orchestrator.bench.run",
                                                   side_effect=AttemptFailure(status, "failure")) as run:
                with self.assertRaises(AttemptFailure):
                    run_with_attempt_budget(None, None, 2)
                run.assert_called_once()


class OwnerSelectionTests(unittest.TestCase):
    def test_owner_requires_complete_fresh_observations_and_breaks_ties_by_node(self):
        from orchestrator.bench import select_owner
        cutoff = 15_000_000_000
        def observation(count, key):
            return {"cutoffMonoNs": cutoff, "sampledMonoNs": cutoff + 5,
                    "distinctRequests": count, "ownedKeys": [key]}

        samples = {4: observation(11, 80), 2: observation(11, 12), 1: observation(0, 3)}
        target, reason = select_owner(samples, {1, 2, 4}, cutoff)
        self.assertIsNone(reason)
        self.assertEqual((target["node"], target["requestShare"], target["affectedKeys"]),
                         (2, .5, ["key-12"]))
        self.assertIsNone(select_owner(samples, {0, 1, 2, 4}, cutoff)[0])
        self.assertIsNone(select_owner({node: observation(0, node) for node in samples}, {1, 2, 4}, cutoff)[0])
        self.assertIsNone(select_owner(samples, {1, 2, 4}, cutoff + 1)[0])
