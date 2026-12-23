import unittest
from unittest.mock import patch

from orchestrator.bench import InfrastructureFailure, run_with_attempt_budget
from orchestrator.calibration import CONCURRENCY, criteria, sweep, validate_rates


class CalibrationTests(unittest.TestCase):
    def test_only_recorded_infrastructure_failures_consume_the_retry_budget(self):
        with patch("orchestrator.bench.run", side_effect=[InfrastructureFailure("RTT miss"), "attempt-002"]) as run:
            self.assertEqual(run_with_attempt_budget(None, None, 2), "attempt-002")
            self.assertEqual(run.call_count, 2)
        with patch("orchestrator.bench.run", side_effect=InfrastructureFailure("RTT miss")) as run:
            with self.assertRaises(InfrastructureFailure):
                run_with_attempt_budget(None, None, 2)
            self.assertEqual(run.call_count, 2)
        with patch("orchestrator.bench.run", side_effect=RuntimeError("Raft failed linearizability")) as run:
            with self.assertRaises(RuntimeError):
                run_with_attempt_budget(None, None, 2)
            self.assertEqual(run.call_count, 1)

    def test_sweep_requires_two_consecutive_small_improvements(self):
        measurements = iter([100, 125, 128, 129])
        limit, plateau, samples = sweep(lambda c: next(measurements))
        self.assertEqual(limit, 64)
        self.assertTrue(plateau)
        self.assertEqual(len(samples), 4)

    def test_incomplete_saturation_produces_a_lower_bound(self):
        limit, plateau, samples = sweep(lambda concurrency: concurrency)
        self.assertEqual(limit, CONCURRENCY[-1])
        self.assertFalse(plateau)
        self.assertEqual(len(samples), len(CONCURRENCY))

    def test_sweep_stops_after_consecutive_zero_rates_and_confirms_the_peak(self):
        measurements = iter([40.0, 0.0, 0.0])
        concurrency, plateau, samples = sweep(lambda concurrency: next(measurements))
        self.assertEqual(concurrency, 8)
        self.assertTrue(plateau)
        self.assertEqual([row["concurrencyPerRegion"] for row in samples], [8, 16, 32])

    def test_open_loop_records_failure_and_validated_lower_bound(self):
        policy = {"minimumRate": 10, "maximumRate": 120, "growthFactor": 1.1, "maxOpenTrials": 8}
        best, upper, observations = validate_rates(100, policy, lambda rate: rate <= 92)
        self.assertEqual((best, upper), (90, 100))
        self.assertEqual([x["offeredRate"] for x in observations], [100, 90])

    def test_any_client_capacity_rejection_fails(self):
        summary = {"cohorts": [{"operation": "all", "region": "all", "offered": 1000, "successes": 999,
                                "arrivalGoodputPerSecond": 100, "outcomes": {"CLIENT_CAPACITY": 1},
                                "schedulerP99LagNs": 100}]}
        self.assertFalse(criteria(summary, 100, 0, 0)["pass"])

    def test_controlled_trials_require_the_verified_leader_in_both_windows(self):
        from orchestrator.calibration import comparable_leadership

        phase = {"leaders": [2], "observedNodes": [0, 1, 2], "selfReportedLeaders": [2]}
        evidence = {"verifiedBeforeWorkload": 2, "warmup": phase, "measurement": phase}
        self.assertTrue(comparable_leadership(evidence, 2, {0, 1, 2}))
        self.assertFalse(comparable_leadership(evidence, 1, {0, 1, 2}))
        for different in ({"leaders": [1, 2]}, {"observedNodes": [0, 2]}, {"leaders": []},
                          {"selfReportedLeaders": []}, {"observations": [{"node": 2, "leader": -1}]}):
            self.assertFalse(comparable_leadership(dict(evidence, measurement=dict(phase, **different)),
                                                   2, {0, 1, 2}))

    def test_geolm_calibration_accepts_native_optimization_after_verified_start(self):
        from orchestrator.calibration import calibration_leadership

        evidence = {"verifiedBeforeWorkload": 2,
                    "warmup": {"leaders": [1, 2], "observedNodes": [0, 1, 2]},
                    "measurement": {"leaders": [1], "observedNodes": [0, 1, 2]}}
        self.assertTrue(calibration_leadership(evidence, "raft-geolm", 2, {0, 1, 2}))
        self.assertFalse(calibration_leadership(evidence, "raft-geolm", 1, {0, 1, 2}))
        self.assertFalse(calibration_leadership(dict(evidence, measurement={}), "raft-geolm", 2, {0, 1, 2}))
        self.assertFalse(calibration_leadership(evidence, "raft", 2, {0, 1, 2}))
