import unittest
from unittest.mock import patch

from orchestrator.bench import InfrastructureFailure, config_digest, run_saved, run_with_attempt_budget
from orchestrator.calibration import (CONCURRENCY, INCONCLUSIVE_GENERATOR, INVALID_INFRASTRUCTURE,
                                      SUSTAINABLE, UNSUSTAINABLE, criteria, sweep, validate_rates)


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
        limit, plateau, samples = sweep(lambda c: {"completionThroughputPerSecond": next(measurements)})
        self.assertEqual(limit, 64)
        self.assertTrue(plateau)
        self.assertEqual(len(samples), 4)

    def test_incomplete_saturation_produces_a_lower_bound(self):
        limit, plateau, samples = sweep(lambda concurrency: {"completionThroughputPerSecond": concurrency})
        self.assertEqual(limit, CONCURRENCY[-1])
        self.assertFalse(plateau)
        self.assertEqual(len(samples), len(CONCURRENCY))

    def test_sweep_stops_after_consecutive_zero_rates_and_confirms_the_peak(self):
        measurements = iter([40.0, 0.0, 0.0, 25.0, 41.0, 41.0])
        concurrency, plateau, samples = sweep(lambda concurrency: {"completionThroughputPerSecond": next(measurements)})
        self.assertEqual(concurrency, 2)
        self.assertTrue(plateau)
        self.assertEqual([row["concurrencyPerRegion"] for row in samples], [8, 16, 32, 1, 2, 4])

    def test_saturated_start_probes_lower_concurrency_immediately(self):
        def measure(concurrency):
            return {"completionThroughputPerSecond": 30 - abs(4 - concurrency),
                    "classification": UNSUSTAINABLE if concurrency == 8 else SUSTAINABLE}

        best, plateau, samples = sweep(measure)
        self.assertEqual(best, 4)
        self.assertFalse(plateau)
        self.assertEqual([row["concurrencyPerRegion"] for row in samples], [8, 1, 2, 4])

    def test_open_loop_records_failure_and_validated_lower_bound(self):
        policy = {"minimumRate": 10, "maximumRate": 120, "growthFactor": 1.1, "maxOpenTrials": 8}
        best, upper, observations = validate_rates(
            100, policy, lambda rate: {"classification": SUSTAINABLE if rate <= 92 else UNSUSTAINABLE})
        self.assertEqual((best, upper), (90, 100))
        self.assertEqual([x["offeredRate"] for x in observations], [100, 90])

    def test_generator_limits_get_at_most_one_lower_probe_without_becoming_a_bound(self):
        policy = {"minimumRate": 10, "maximumRate": 120, "growthFactor": 1.1, "maxOpenTrials": 8}
        best, upper, observations = validate_rates(
            100, policy, lambda rate: {"classification": INCONCLUSIVE_GENERATOR})
        self.assertEqual((best, upper), (None, None))
        self.assertEqual([x["offeredRate"] for x in observations], [100, 90])

    def test_infrastructure_and_generator_stop_search_above_existing_passing_rate(self):
        policy = {"minimumRate": 10, "maximumRate": 120, "growthFactor": 1.1, "maxOpenTrials": 8}
        for outcome in (INVALID_INFRASTRUCTURE, INCONCLUSIVE_GENERATOR):
            with self.subTest(outcome=outcome):
                trials = iter([SUSTAINABLE, outcome])
                best, upper, observations = validate_rates(100, policy, lambda _: {"classification": next(trials)})
                self.assertEqual((best, upper), (100, None))
                self.assertEqual([x["classification"] for x in observations], [SUSTAINABLE, outcome])

    def test_passing_fallback_does_not_reapproach_a_generator_limited_rate(self):
        policy = {"minimumRate": 10, "maximumRate": 120, "growthFactor": 1.1, "maxOpenTrials": 8}
        trials = iter([INCONCLUSIVE_GENERATOR, SUSTAINABLE])
        best, upper, observations = validate_rates(100, policy, lambda _: {"classification": next(trials)})
        self.assertEqual((best, upper), (90, None))
        self.assertEqual([x["offeredRate"] for x in observations], [100, 90])

    def test_client_capacity_rejection_can_reflect_downstream_overload(self):
        summary = {"cohorts": [{"operation": "all", "region": "all", "offered": 1000, "successes": 999,
                                "arrivalGoodputPerSecond": 100, "outcomes": {"CLIENT_CAPACITY": 1},
                                "schedulerP99LagNs": 100}]}
        outcome = criteria(summary, 100, 0, 0)
        self.assertTrue(outcome["generatorHealthy"])
        self.assertEqual(outcome["classification"], UNSUSTAINABLE)
        self.assertEqual(outcome["failureMode"], "CLIENT_OUTSTANDING_LIMIT")
        summary["generator"] = {"worstRegionalSchedulerP99LagNs": 6_000_000}
        self.assertEqual(criteria(summary, 100, 0, 0)["classification"], INCONCLUSIVE_GENERATOR)

    def test_poisson_sampling_shortfall_is_not_a_protocol_failure(self):
        population = {"region": "all", "operation": "all", "offered": 47, "successes": 47,
                      "scheduledPerSecond": 47 / 60, "arrivalGoodputPerSecond": 47 / 60,
                      "outcomes": {}, "schedulerP99LagNs": 100}
        summary = {"cohorts": [population]}
        self.assertEqual(criteria(summary, 1, 0, 0)["classification"], SUSTAINABLE)
        summary["generator"] = {"worstRegionalSchedulerP99LagNs": 6_000_000}
        self.assertFalse(criteria(summary, 1, 0, 0)["generatorHealthy"])
        summary.pop("generator")
        population["successes"] -= 1
        self.assertEqual(criteria(summary, 1, 0, 0)["classification"], UNSUSTAINABLE)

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


class CalibrationResumeTests(unittest.TestCase):
    def test_explicit_capacity_and_trial_reuse_keep_original_evidence(self):
        import json
        from pathlib import Path
        from tempfile import TemporaryDirectory

        from orchestrator.bench import Plan, json_write
        from orchestrator.calibration import (calibrate, calibration_identity, check_reused_trial,
                                              load_reuse, measure_trial, trial_plan)
        from orchestrator.campaign import calibration_capacity

        image = {"id": "sha256:example", "digests": [], "commit": "test"}
        policy = {"minimumRate": 10, "maximumRate": 40, "maxOpenTrials": 1, "growthFactor": 1.1,
                  "maxBacklogGrowthPerSecond": 0, "maxInfrastructureAttempts": 2}
        base = Plan(Path("configurations/experiments/raft-t1-pilot.json"))
        base = Plan.from_config(dict(base.config, networkManifest=str(base.network_path)))
        with TemporaryDirectory() as temporary, patch("orchestrator.bench.image_identity", return_value=image), \
                patch("orchestrator.bench.run") as run:
            results = Path(temporary)
            old = calibration_identity(base, policy, {"tooling": "old"})
            current = calibration_identity(base, policy, {"tooling": "current"})
            old_key, current_key = map(config_digest, (old, current))
            source = results / "calibration" / old_key
            source.mkdir(parents=True)
            json_write(source / "identity.json", old)
            leader = base.preferred
            phase = {"leaders": [leader], "selfReportedLeaders": [leader],
                     "observedNodes": [m["id"] for m in base.members]}
            summary = {"leadership": {"verifiedBeforeWorkload": leader, "warmup": phase, "measurement": phase},
                       "cohorts": [{"operation": "all", "region": "all", "offered": 100, "successes": 100,
                                    "completionThroughputPerSecond": 40, "arrivalGoodputPerSecond": 40,
                                    "outcomes": {}, "schedulerP99LagNs": 100}]}
            rows = []
            for index, (stage, concurrency, rate) in enumerate((
                    ("closed-loop-confirmation", 8, None), ("open-loop-validation", None, 40),
                    ("open-loop-confirmation", None, 40))):
                effective = trial_plan(base, old, index, stage, concurrency, rate).effective(image)
                attempt = results / "runs" / config_digest(effective)[:20] / "attempt-001"
                attempt.mkdir(parents=True)
                json_write(attempt / "status.json", {"status": "COMPLETED"})
                json_write(attempt / "config.json", effective)
                json_write(attempt / "env.json", {})
                json_write(attempt / "summary.json", summary)
                for index, region in enumerate(base.regions):
                    raw = attempt / f"client-{index}/results/region-{index}-client-0/operations.csv"
                    raw.parent.mkdir(parents=True)
                    json_write(raw.with_name("config.yaml"), {"region": region})
                    raw.write_text("first_send_ns,terminal_ns\n")
                rows.append(dict(measure_trial(attempt, effective, policy), stage=stage, offeredRate=rate,
                                 concurrencyPerRegion=concurrency, attempt=str(attempt)))
            json_write(source / "measurements.json", rows)
            json_write(source / "capacity.json", {"status": "VALIDATED", "sustainableOfferedRate": 40,
                                                  "calibrationIdentity": old_key, "failedUpperBound": None})
            saved = (attempt / "config.json").read_bytes()
            with self.assertRaisesRegex(ValueError, "No validated capacity"):
                calibration_capacity(base, results, current)
            approval = {"currentIdentity": current_key, "originalIdentity": old_key, "mode": "capacity",
                        "changes": ["search"], "reason": "Owner reviewed the search-loop change."}
            approval_path = results / "approvals.json"
            json_write(approval_path, [approval])
            artifact = calibrate(base, policy, results, environment=current["environment"],
                                 reuse=load_reuse(approval_path))
            self.assertFalse((artifact / "capacity.json").exists())
            provenance = json.loads((artifact / "reuse.json").read_text())
            self.assertEqual(provenance["evidenceAttempts"], [row["attempt"] for row in rows])
            self.assertEqual(provenance["scope"]["protocol"], "raft")

            revised = calibration_identity(base, dict(policy, maxOpenTrials=2), {"tooling": "revised"})
            selections = [str(Path(row["attempt"]).relative_to(results / "runs")) for row in rows]
            replay = dict(approval, currentIdentity=config_digest(revised), mode="trials", attempts=selections)
            with patch("orchestrator.calibration.sweep", return_value=(8, True, [])):
                artifact = calibrate(base, revised["policy"], results, environment=revised["environment"],
                                     reuse={replay["currentIdentity"]: replay})
            replayed = json.loads((artifact / "measurements.json").read_text())
            self.assertEqual([row["attempt"] for row in replayed], [row["attempt"] for row in rows])
            self.assertEqual(calibration_capacity(base, results, revised, replay)["passing"], 40)
            with self.assertRaisesRegex(ValueError, "explicit trial reuse approval"):
                calibration_capacity(base, results, revised)

            expected = trial_plan(base, current, 9, "open-loop-confirmation", None, 40).effective(image)
            selection = f"{attempt.parent.name}/{attempt.name}"
            trial_approval = dict(approval, mode="trials", changes=["measurement"], attempts=[selection])
            with patch("orchestrator.report.summarize", return_value=(summary, [])) as summarize:
                result = check_reused_trial(results, attempt, trial_approval, current, old, expected)
                summarize.assert_called_once_with(attempt)
            self.assertEqual(result["validation"]["classification"], SUSTAINABLE)
            self.assertEqual((attempt / "config.json").read_bytes(), saved)
            raw.unlink()
            with self.assertRaisesRegex(ValueError, "Missing or incompatible retained calibration evidence|Missing raw"):
                check_reused_trial(results, attempt, trial_approval, current, old, expected)
            run.assert_not_called()

    def test_resuming_exhausted_infrastructure_trial_does_not_repeat_it(self):
        from pathlib import Path
        from tempfile import TemporaryDirectory

        with TemporaryDirectory() as temporary, patch("orchestrator.bench.run") as run:
            results = Path(temporary)
            expected = {"config": {"protocol": "raft"}, "image": {"id": "sha256:example"}}
            attempt = results / "runs" / config_digest(expected)[:20] / "attempt-001"
            attempt.mkdir(parents=True)
            status = attempt / "status.json"
            status.write_text('{"schemaVersion":2,"status":"INFRA_FAILED","error":"RTT miss"}')
            with self.assertRaises(InfrastructureFailure):
                run_saved(None, results, 1, expected)
            status.write_text('{"schemaVersion":2,"status":"PROTOCOL_FAILED","error":"Process exited"}')
            with self.assertRaisesRegex(RuntimeError, "PROTOCOL_FAILED"):
                run_saved(None, results, 1, expected)
            run.assert_not_called()

    def test_interruption_replays_raw_steps_without_consuming_new_attempts(self):
        import json
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from orchestrator.bench import Plan, config_digest
        from orchestrator.calibration import calibrate

        config = Path("configurations/experiments/raft-t1-pilot.json")
        image = {"id": "sha256:example", "digests": [], "commit": "test"}
        policy = {"minimumRate": 10, "maximumRate": 40, "maxOpenTrials": 1, "growthFactor": 1.1,
                  "maxBacklogGrowthPerSecond": 0, "maxInfrastructureAttempts": 2}
        calls = []
        configs = []

        def trial(plan, results, expected, reuse):
            stage = plan.config["calibration"]["phase"]
            calls.append(stage)
            configs.append(plan)
            if len(calls) == 4:
                raise KeyboardInterrupt
            attempt = results / "runs" / config_digest(expected)[:20] / "attempt-001"
            attempt.mkdir(parents=True)
            (attempt / "status.json").write_text('{"status":"COMPLETED","correctness":"NOT_CHECKED"}')
            leader = plan.preferred
            phase = {"leaders": [leader], "selfReportedLeaders": [leader],
                     "observedNodes": [m["id"] for m in plan.members]}
            successful = 98 if stage == "open-loop-confirmation" and results.name == "failure" else 100
            summary = {"leadership": {"verifiedBeforeWorkload": leader, "warmup": phase, "measurement": phase},
                       "cohorts": [{"operation": "all", "region": "all", "offered": 100, "successes": successful,
                                    "completionThroughputPerSecond": 40, "arrivalGoodputPerSecond": 40,
                                    "outcomes": {}, "schedulerP99LagNs": 100}]}
            (attempt / "summary.json").write_text(json.dumps(summary))
            (attempt / "config.json").write_text(json.dumps(expected))
            for index in range(len(plan.regions)):
                raw = attempt / f"client-{index}/results/test/operations.csv"
                raw.parent.mkdir(parents=True)
                raw.write_text("first_send_ns,terminal_ns\n")
            return attempt

        with TemporaryDirectory() as temporary, patch("orchestrator.bench.image_identity", return_value=image), \
                patch("orchestrator.bench.run", side_effect=trial):
            results = Path(temporary)
            base = Plan(config)
            with self.assertRaises(KeyboardInterrupt):
                calibrate(base, policy, results, environment={"bootId": "first"})
            artifact = next((results / "calibration").iterdir())
            self.assertEqual(len(json.loads((artifact / "measurements.json").read_text())), 3)
            (artifact / "measurements.json").unlink()
            self.assertEqual(calibrate(base, policy, results, environment={"bootId": "first"}), artifact)
            capacity = json.loads((artifact / "capacity.json").read_text())
            self.assertEqual(capacity["sustainableOfferedRate"], 40)
            self.assertEqual(calls, ["closed-loop-sweep"] * 7 +
                             ["closed-loop-confirmation", "open-loop-validation", "open-loop-confirmation"])
            calibrate(base, policy, results, environment={"bootId": "first"})
            self.assertEqual(len(calls), 10)
            previous, confirm = configs[-2:]
            self.assertNotEqual(confirm.seed, previous.seed)
            self.assertEqual(confirm.environment_seed, previous.environment_seed)
            self.assertEqual(confirm.preferred, previous.preferred)
            self.assertEqual(confirm.timeline, {"warmup": 35, "measureEnd": 95})
            self.assertEqual(configs[0].timeline, {"warmup": 35, "measureEnd": 65})
            self.assertNotEqual(calibrate(base, policy, results, environment={"bootId": "second"}), artifact)
            self.assertEqual(len(calls), 19)
            failed = calibrate(base, policy, results / "failure", environment={"bootId": "first"})
            capacity = json.loads((failed / "capacity.json").read_text())
            self.assertEqual(capacity["status"], "BLOCKED")
            self.assertIsNone(capacity["sustainableOfferedRate"])
            self.assertIsNone(capacity["failedUpperBound"])
            self.assertEqual(capacity["highestPassingSearchRate"], 40)
            self.assertEqual(capacity["openConfirmation"]["classification"], UNSUSTAINABLE)
