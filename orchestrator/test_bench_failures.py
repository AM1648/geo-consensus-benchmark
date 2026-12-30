import json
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
    def test_missing_qualification_stops_before_replica_startup(self):
        from contextlib import nullcontext
        from orchestrator.bench import Plan, QualificationRequired, attempt_status, identify, run

        plan = Plan(Path("configurations/experiments/raft-t1-pilot.json"))
        with TemporaryDirectory() as tmp, patch("orchestrator.bench.image_identity",
                return_value={"id": "test"}), patch("orchestrator.bench.host_lock", side_effect=nullcontext), \
                patch("orchestrator.bench.host_evidence", return_value={"physicalQualificationBlockers": []}), \
                patch("orchestrator.bench.network_qualification_key", return_value={"bootId": "test"}), \
                patch("orchestrator.bench.render") as render:
            results = Path(tmp)
            run_id, effective = identify(plan)
            with self.assertRaisesRegex(QualificationRequired, "Use the same --results"):
                run(plan, results)
            render.assert_not_called()
            status = attempt_status(results, run_id, effective, 1)
            self.assertEqual(status["attempts"][0]["status"], "QUALIFICATION_REQUIRED")
            self.assertEqual(status["remainingInfrastructureAttempts"], 1)

    def test_qualification_prerequisite_can_resume_without_consuming_retries(self):
        from orchestrator.bench import (QUALIFICATION_ERROR, QualificationRequired, attempt_status,
                                        config_digest, json_write, run_saved)

        with TemporaryDirectory() as tmp:
            results = Path(tmp)
            effective = {"image": {"id": "test"}, "members": [{"id": 0}]}
            run_id = config_digest(effective)[:20]
            old = results / "runs" / run_id / "attempt-001"
            old.mkdir(parents=True)
            status = {"status": "AMBIGUOUS", "schemaVersion": 2, "correctness": "NOT_CHECKED",
                      "endedEpochNs": 10, "error": f"RuntimeError: {QUALIFICATION_ERROR}"}
            json_write(old / "status.json", status)
            env = {"qdiscsBefore": {}, "processChecks": {"beforeCleanup": {"node-0": state(running=True)}}}
            json_write(old / "env.json", dict(env, startMonoNs=20))
            self.assertEqual(attempt_status(results, run_id, effective, 1)["state"], "BLOCKED")
            json_write(old / "env.json", env)
            saved_status = (old / "status.json").read_bytes()
            self.assertEqual(attempt_status(results, run_id, effective, 1)["state"], "PENDING")
            new = old.with_name("attempt-002")
            new.mkdir()
            json_write(new / "status.json", {"status": "QUALIFICATION_REQUIRED", "schemaVersion": 2})
            state_after = attempt_status(results, run_id, effective, 1)
            self.assertEqual((state_after["state"], state_after["remainingInfrastructureAttempts"]), ("PENDING", 1))
            with patch("orchestrator.bench.run", side_effect=QualificationRequired(QUALIFICATION_ERROR)) as launch:
                with self.assertRaises(QualificationRequired):
                    run_saved(None, results, 1, effective)
                launch.assert_called_once()
            with patch("orchestrator.bench.run", return_value=new) as launch:
                self.assertEqual(run_saved(None, results, 1, effective), new)
                launch.assert_called_once()
            self.assertEqual((old / "status.json").read_bytes(), saved_status)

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

    def test_common_crash_records_observed_leader_and_failed_restart(self):
        from orchestrator.bench import Plan

        plan = Plan(Path("configurations/experiments/readiness-t1.json"),
                    {"initialLeader": 0, "fault": {"kind": "node-crash", "node": 1}})
        with TemporaryDirectory() as tmp, patch("orchestrator.bench.sleep_until") as wait:
            compose = Mock(directory=Path(tmp))
            compose.progress.return_value = [
                {"node": m["id"], "leader": 1, "term": 2, "commit": 7, "mono": time.monotonic_ns()}
                for m in plan.members]
            compose.side_effect = [None, OSError("restart failed")]
            with self.assertRaisesRegex(OSError, "restart failed"):
                inject(compose, plan, 1000, Mock(), set())
            self.assertEqual([call.args[0] for call in wait.call_args_list], [1120, 1140])
            event = json.loads((compose.directory / "fault.json").read_text())
            self.assertEqual(event["observedLeaderAtInjection"], 1)
            self.assertEqual(event["nodes"], [1])
            self.assertLessEqual(event["injectedMonoNs"], event["healMonoNs"])
            self.assertNotIn("healedMonoNs", event)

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
