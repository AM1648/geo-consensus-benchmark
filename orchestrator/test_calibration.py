import unittest
from unittest.mock import patch

from orchestrator.bench import InfrastructureFailure, config_digest, run_saved, run_with_attempt_budget
from orchestrator.calibration import (CONCURRENCY, INCONCLUSIVE_GENERATOR, INVALID_INFRASTRUCTURE,
                                      SUSTAINABLE, UNSUSTAINABLE, adaptive_search, closed_estimate, criteria, sweep)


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
        plateau, samples = sweep(lambda c: {"completionThroughputPerSecond": next(measurements)})
        self.assertTrue(plateau)
        self.assertEqual(len(samples), 4)

    def test_closed_estimate_excludes_unsustainable_sweep_and_confirms_lower_concurrency(self):
        attempts = []

        def measure(stage, concurrency):
            attempts.append((stage, concurrency))
            throughput = {8: 59, 4: 45, 2: 40, 1: 20}[concurrency]
            fails = concurrency == 8 or (stage == "closed-loop-confirmation" and concurrency == 4)
            return {"completionThroughputPerSecond": throughput, "classification": UNSUSTAINABLE if fails else SUSTAINABLE}

        rate, plateau, samples = closed_estimate(measure, lambda _: None)
        self.assertEqual(rate, 40)
        self.assertFalse(plateau)
        self.assertEqual([row["concurrencyPerRegion"] for row in samples], [8, 1, 2, 4])
        self.assertEqual(attempts[-2:], [("closed-loop-confirmation", 4), ("closed-loop-confirmation", 2)])

    def test_open_loop_halves_expands_and_refines_without_duplicate_probes(self):
        policy = {"minimumRate": 1, "maximumRate": 200, "growthFactor": 1.5, "maxOpenTrials": 12}
        best, upper, highest, search, confirmations, blocked = adaptive_search(
            200, policy, lambda r: {"classification": SUSTAINABLE if r <= 65 else UNSUSTAINABLE},
            lambda _: {"classification": SUSTAINABLE})
        self.assertEqual((best, upper, highest, blocked), (62, 68, 62, None))
        self.assertEqual([x["offeredRate"] for x in search], [100, 50, 75, 62, 68])
        self.assertEqual([x["offeredRate"] for x in confirmations], [62])

    def test_generator_failures_allow_descent_without_becoming_a_service_bound(self):
        policy = {"minimumRate": 1, "maximumRate": 120, "growthFactor": 1.5, "maxOpenTrials": 8}
        best, upper, _, search, _, blocked = adaptive_search(
            160, policy, lambda r: {"classification": INCONCLUSIVE_GENERATOR if r > 20 else SUSTAINABLE},
            lambda _: {"classification": SUSTAINABLE})
        self.assertEqual((best, upper, blocked), (20, None, None))
        self.assertEqual([x["offeredRate"] for x in search][:3], [80, 40, 20])

    def test_infrastructure_failure_blocks_even_with_a_passing_observation(self):
        policy = {"minimumRate": 1, "maximumRate": 120, "growthFactor": 1.5, "maxOpenTrials": 8}
        trials = iter([SUSTAINABLE, INVALID_INFRASTRUCTURE])
        best, upper, highest, _, confirmations, blocked = adaptive_search(
            100, policy, lambda _: {"classification": next(trials)},
            lambda _: self.fail("Invalid infrastructure must block confirmation"))
        self.assertEqual((best, upper, highest, confirmations), (None, None, 50, []))
        self.assertIn(INVALID_INFRASTRUCTURE, blocked)

    def test_rejected_confirmation_refines_lower_and_preserves_service_bound(self):
        policy = {"minimumRate": 1, "maximumRate": 60, "growthFactor": 1.5, "maxOpenTrials": 20}
        best, upper, highest, search, confirm, blocked = adaptive_search(
            60, policy, lambda _: {"classification": SUSTAINABLE},
            lambda r: {"classification": SUSTAINABLE if r < 60 else UNSUSTAINABLE})
        self.assertEqual((best, upper, highest, blocked), (56, 60, 60, None))
        self.assertEqual([x["offeredRate"] for x in confirm], [60, 56])
        self.assertEqual(len({x["offeredRate"] for x in search}), len(search))

    def test_confirms_at_most_three_rates_with_one_search_budget(self):
        policy = {"minimumRate": 1, "maximumRate": 60, "growthFactor": 1.5, "maxOpenTrials": 20}
        best, _, _, search, confirm, blocked = adaptive_search(
            60, policy, lambda _: {"classification": SUSTAINABLE}, lambda _: {"classification": UNSUSTAINABLE})
        self.assertIsNone(best)
        self.assertEqual(len(confirm), 3)
        self.assertLessEqual(len(search), policy["maxOpenTrials"])
        self.assertIn("Three", blocked)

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
    def test_ramp_change_allows_only_equivalent_closed_loop_trials(self):
        import json
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from orchestrator.bench import Plan, json_write
        from orchestrator.calibration import approved_source, calibration_identity, trial_conditions, trial_plan

        base = Plan(Path("configurations/experiments/raft-t1-pilot.json"))
        base = Plan.from_config(dict(base.config, networkManifest=str(base.network_path)))
        ramp = Plan.from_config(dict(base.config, workload=dict(base.config["workload"], rampUpSeconds=20)))
        image = {"id": "test"}
        with TemporaryDirectory() as temporary, patch("orchestrator.bench.image_identity", return_value=image):
            results = Path(temporary)
            old, new = (calibration_identity(plan, {}, {}) for plan in (base, ramp))
            old["timing"] = {k: v for k, v in old["timing"].items() if not k.startswith("openLoop")}
            old["base"]["preflightProfile"] = "representative-peer-rtt-v2"
            old_key, new_key = map(config_digest, (old, new))
            source = results / "calibration" / old_key / "identity.json"
            source.parent.mkdir(parents=True)
            json_write(source, old)
            approval = {"originalIdentity": old_key, "currentIdentity": new_key, "mode": "trials", "changes": ["execution"]}
            self.assertEqual(approved_source(results, new, approval)[1], json.loads(source.read_text()))
            previous = dict(old, timing=dict(old["timing"], warmup=35))
            previous["timing"].pop("closedLoopRamp")
            previous_key = config_digest(previous)
            archive = results / "calibration" / previous_key / "identity.json"
            archive.parent.mkdir()
            json_write(archive, previous)
            with self.assertRaisesRegex(ValueError, "matching timing"):
                approved_source(results, new, dict(approval, originalIdentity=previous_key))
            with self.assertRaisesRegex(ValueError, "matching timing"):
                approved_source(results, new, dict(approval, mode="capacity"))
            for stage, concurrency, rate in [("closed-loop-sweep", 8, None), ("open-loop-confirmation", None, 50)]:
                flat, ramped = (trial_plan(plan, identity, 0, stage, concurrency, rate).effective(image)
                                for plan, identity in ((base, old), (ramp, new)))
                flat["preflightProfile"] = "representative-peer-rtt-v2"
                if concurrency is None:
                    flat["config"]["workload"].pop("rampUpSeconds")
                    flat["timelineSeconds"] = {"warmup": 35, "measureEnd": 95}
                self.assertNotEqual(trial_conditions(flat), trial_conditions(ramped))
                self.assertEqual(trial_conditions(flat, approval) == trial_conditions(ramped, approval), concurrency is not None)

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
                                    "completionThroughputPerSecond": 80, "arrivalGoodputPerSecond": 40,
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
            with patch("orchestrator.calibration.sweep", return_value=(True, [{"concurrencyPerRegion": 8,
                    "classification": SUSTAINABLE, "completionThroughputPerSecond": 80}])):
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
            self.assertEqual(capacity["sustainableOfferedRate"], 20)
            self.assertEqual(calls, ["closed-loop-sweep"] * 7 +
                             ["closed-loop-confirmation", "open-loop-validation", "open-loop-confirmation"])
            calibrate(base, policy, results, environment={"bootId": "first"})
            self.assertEqual(len(calls), 10)
            previous, confirm = configs[-2:]
            self.assertNotEqual(confirm.seed, previous.seed)
            self.assertEqual(confirm.environment_seed, previous.environment_seed)
            self.assertEqual(confirm.preferred, previous.preferred)
            self.assertEqual(confirm.timeline, {"warmup": 90, "measureEnd": 150})
            self.assertEqual(confirm.config["workload"]["rampUpSeconds"], 40)
            self.assertNotIn("rampUpSeconds", configs[0].config["workload"])
            self.assertEqual(configs[0].timeline, {"warmup": 60, "measureEnd": 90})
            self.assertEqual(configs[0].config["closedLoopRampSeconds"], 20)
            self.assertNotEqual(calibrate(base, policy, results, environment={"bootId": "second"}), artifact)
            self.assertEqual(len(calls), 19)
            failed = calibrate(base, policy, results / "failure", environment={"bootId": "first"})
            capacity = json.loads((failed / "capacity.json").read_text())
            self.assertEqual(capacity["status"], "BLOCKED")
            self.assertIsNone(capacity["sustainableOfferedRate"])
            self.assertEqual(capacity["failedUpperBound"], 20)
            self.assertEqual(capacity["highestPassingSearchRate"], 20)
            self.assertEqual(capacity["openConfirmation"]["classification"], UNSUSTAINABLE)
