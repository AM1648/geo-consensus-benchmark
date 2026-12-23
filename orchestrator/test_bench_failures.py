from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

from orchestrator.bench import AttemptFailure, inject, process_problem, run_with_attempt_budget


def state(code=0, running=False, oom=False):
    return {"Running": running, "Status": "running" if running else "exited",
            "ExitCode": code, "OOMKilled": oom, "Error": ""}


class ProcessFailureTests(unittest.TestCase):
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
                                   members=[{"id": 0}], paxos=False)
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
