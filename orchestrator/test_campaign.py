import copy
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from orchestrator.bench import PROTOCOLS, Plan, config_digest, json_write, process_token
from orchestrator.campaign import (calibrate_groups, execute, freeze, generate, list_batches, read_plan, status, write_new)


IMAGE = {"id": "sha256:example", "digests": [], "commit": "test"}
SMOKE = Path("configurations/experiments/raft-smoke.json").resolve()
PRODUCTION = Path("configurations/experiments/raft-t1-pilot.json").resolve()


class CampaignTests(unittest.TestCase):
    def test_primary_rejects_legacy_warmup_and_standalone_preserves_diagnostic_override(self):
        config = json.loads(PRODUCTION.read_text())
        primary = dict(config, primaryCampaign="test")
        with self.assertRaisesRegex(ValueError, "Primary performance requires"):
            Plan.from_config(primary)
        ramped = dict(config["workload"], rampUpSeconds=20)
        with self.assertRaisesRegex(ValueError, "Primary performance requires"):
            Plan.from_config(dict(primary, workload=ramped, performanceWarmupSeconds=35))
        diagnostic = Plan.from_config(dict(config, workload=ramped, performanceWarmupSeconds=90))
        self.assertEqual(diagnostic.timeline, {"warmup": 90, "measureEnd": 150})

    def test_open_loop_defaults_overrides_and_retained_timing(self):
        config = json.loads(PRODUCTION.read_text())
        normal = Plan.from_config(config).effective(IMAGE)
        self.assertEqual(normal["config"]["performanceWarmupSeconds"], 90)
        self.assertEqual(normal["config"]["workload"]["rampUpSeconds"], 40)
        self.assertNotIn("rampUpSeconds", config["workload"])
        flat = Plan.from_config(dict(config, workload=dict(config["workload"], rampUpSeconds=0)))
        self.assertEqual(flat.timeline, normal["timelineSeconds"])
        self.assertNotEqual(config_digest(flat.effective(IMAGE)), config_digest(normal))
        extended = Plan.from_config(dict(config, diagnosticMeasureEnd=200))
        self.assertEqual(extended.timeline, {"warmup": 90, "measureEnd": 200})
        self.assertEqual(Plan.from_effective(extended.effective(IMAGE)).timeline, extended.timeline)
        for warmup, overrides in [(10, {}), (35, {"performanceWarmupSeconds": 35}),
                                   (35, {"calibration": {"phase": "open-loop-validation"}})]:
            old = dict(normal, config=config | overrides,
                       timelineSeconds={"warmup": warmup, "measureEnd": warmup + 60})
            self.assertEqual(Plan.from_effective(old).effective(IMAGE), old)
        self.assertEqual(Plan(SMOKE).timeline, {"warmup": 3, "measureEnd": 13})

    def test_retry_diagnostics_are_matched_standalone_runs(self):
        from orchestrator.bench import render, run_suite
        from orchestrator.calibration import calibration_identity
        path = Path("configurations/experiments/m8-retry-diagnostic-suite.json")
        with patch("orchestrator.bench.image_identity", return_value=IMAGE), patch(
                "orchestrator.bench.run_saved", return_value=None) as saved, patch("orchestrator.bench.announce"):
            run_suite(path, self.root, resume=True)
        plans = [call.args[0] for call in saved.call_args_list]
        self.assertEqual(len(plans), 16)
        self.assertEqual(len({config_digest(plan.effective(IMAGE)) for plan in plans}), 16)
        self.assertEqual({(p.config["workload"]["globalRate"], p.seed) for p in plans},
                         {(rate, seed) for rate in (59, 62) for seed in (21, 118012026)})
        for start in range(0, 16, 4):
            block = plans[start:start + 4]
            self.assertEqual({p.config["diagnosticRetryPolicy"] for p in block}, set("ABCD"))
            for plan in block:
                self.assertEqual((plan.protocol, plan.environment_seed, plan.image),
                                 ("wpaxos", 21, "geoconsensus:m8-retry-diagnostics"))
                self.assertEqual(plan.timeline, {"warmup": 90, "measureEnd": 150})
                self.assertEqual(plan.config["workload"], block[0].config["workload"])
                self.assertEqual(plan.config["workload"]["rampUpSeconds"], 40)
        render(plans[0], self.root)
        client = json.loads((self.root / "client-0/client.json").read_text())
        self.assertEqual(client["diagnosticRetry"], plans[0].effective(IMAGE)["diagnosticRetry"])
        self.assertEqual(client["diagnosticRetry"]["backoffMs"], [100])
        with self.assertRaisesRegex(ValueError, "Diagnostic retries"):
            calibration_identity(plans[0], {}, {})
        json_write(self.root / "base.json", plans[0].config)
        with self.assertRaisesRegex(ValueError, "Diagnostic retries"):
            self.generate()
        for override in ({"primaryCampaign": "test"}, {"calibration": {}}, {"closedLoopConcurrency": 1},
                         {"diagnosticRetryPolicy": "invalid"}, {"diagnosticRetryPolicy": []}):
            with self.assertRaisesRegex(ValueError, "diagnosticRetryPolicy"):
                Plan.from_config(plans[0].config | override)
        self.assertNotIn("diagnosticRetry", Plan(PRODUCTION).effective(IMAGE))

    def test_diagnostic_fault_extension_preserves_ten_seconds_of_cooldown(self):
        from orchestrator.bench import render

        config = json.loads(PRODUCTION.read_text())
        config["fault"] = {"kind": "node-crash", "node": 0}
        normal = Plan.from_config(config)
        extended = Plan.from_config(dict(config, diagnosticMeasureEnd=380))
        self.assertEqual(normal.timeline, {"warmup": 90, "referenceStart": 90, "inject": 120, "heal": 140,
                                           "measureEnd": 260, "cooldownEnd": 270})
        self.assertEqual(extended.timeline, dict(normal.timeline, measureEnd=380, cooldownEnd=390))
        self.assertNotEqual(config_digest(normal.effective(IMAGE)), config_digest(extended.effective(IMAGE)))
        for plan in (normal, extended):
            effective = plan.effective(IMAGE)
            restored = Plan.from_effective(effective)
            self.assertEqual(restored.effective(IMAGE), effective)
            render(restored, self.root)
            client = json.loads((self.root / "client-0/client.json").read_text())
            self.assertEqual(client["workload"]["rampUpSeconds"], 40)
            self.assertEqual(client["durationMs"], plan.timeline["measureEnd"] * 1000)

        old = dict(normal.effective(IMAGE), config=dict(config, diagnosticMeasureEnd=200),
                   timelineSeconds={"warmup": 35, "referenceStart": 35, "inject": 65, "heal": 85,
                                    "measureEnd": 200, "cooldownEnd": 210})
        self.assertEqual(Plan.from_effective(old).effective(IMAGE), old)

    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.spec_path = self.root / "spec.json"
        base = json.loads(SMOKE.read_text())
        base["nodeLimits"]["calls"] = 96
        base_path = self.root / "base.json"
        json_write(base_path, base)
        self.spec = {
            "purpose": "pilot", "orderSeed": 57, "batchSize": 5, "maxInfrastructureAttempts": 2,
            "baseConfig": str(base_path), "repetitions": [{"id": "a", "seed": 17}, {"id": "b", "seed": 22}],
            "groups": [{"id": "locality", "cells": [{"id": "global"},
                                                  {"id": "local", "locality": "LOCAL_95"}]},
                       {"id": "overlap", "cells": [{"id": "same"}]}],
        }

    def generate(self):
        json_write(self.spec_path, self.spec)
        return generate(self.spec_path, self.root, inspect=lambda image: IMAGE)

    def test_exact_deduplication_and_deterministic_paired_batches(self):
        plan = self.generate()
        self.assertEqual(self.generate(), plan)
        self.assertEqual(len(plan["runs"]), 20)
        self.assertEqual(len(plan["batches"]), 4)
        references = plan["groups"][0]["cells"][0]["repetitions"]
        self.assertEqual(references, plan["groups"][1]["cells"][0]["repetitions"])
        for rep in references:
            self.assertEqual(set(rep["runs"]), set(PROTOCOLS))
            configs = [plan["runs"][run_id] for run_id in rep["runs"].values()]
            self.assertEqual({e["config"]["workload"]["seed"] for e in configs}, {rep["seed"]})
            self.assertEqual(len({e["requestedInitialLeader"] for e in configs if "wpaxos" not in e}), 1)
        self.assertEqual(list_batches(plan, self.root)[0]["counts"], {"PENDING": 5})
        self.assertNotEqual(list(plan["batches"].values())[0], list(references[0]["runs"].values()))

    def test_scheduled_faults_and_primary_controlled_leaders(self):
        self.spec["baseConfig"] = str(PRODUCTION)
        self.spec["purpose"] = "primary"
        self.spec["groups"] = [{"id": "fault", "cells": [
            {"id": "different", "topology": "T2", "readPercent": 95, "distribution": "UNIFORM",
             "locality": "LOCAL_80", "globalRate": 11,
             "fault": [{"kind": "region-crash", "region": "us-east"}, {"kind": "targeted"}]}]}]
        plan = self.generate()
        for effective in plan["runs"].values():
            config = effective["config"]
            self.assertEqual(config["topology"], "T2")
            self.assertEqual(config["workload"]["globalRate"], 11)
            self.assertEqual(config["workload"]["readPercent"], 95)
            self.assertEqual(config["workload"]["distribution"], "UNIFORM")
            wpaxos = config["protocol"] == "wpaxos"
            self.assertEqual(config["requireInitialLeader"], not wpaxos)
            kind = config["fault"]["kind"]
            self.assertEqual(kind, "region-crash" if config["workload"]["seed"] == 17 else
                             "leader-owner-crash")
        with self.assertRaisesRegex(ValueError, "Freeze"):
            execute(plan, self.root, "batch-001", None)
        first = set(plan["runs"])
        self.spec["groups"][0]["id"] = "different-campaign"
        self.assertFalse(first & set(self.generate()["runs"]))

    def test_freeze_validates_current_identity_and_rejects_tampering(self):
        path = self.root / "draft.json"
        write_new(path, self.generate())
        with self.assertRaises(FileExistsError):
            write_new(path, {})
        with self.assertRaisesRegex(ValueError, "changed"):
            freeze(path, inspect=lambda image: dict(IMAGE, id="sha256:changed"))
        frozen = freeze(path, inspect=lambda image: IMAGE)
        target = self.root / "frozen.json"
        write_new(target, frozen)
        self.assertEqual(read_plan(target), frozen)
        changed = dict(frozen, orderSeed=1)
        json_write(target, changed)
        with self.assertRaisesRegex(ValueError, "hash"):
            read_plan(target)

    def test_primary_performance_warmup_preserves_measurement_duration_and_fault_schedule(self):
        from orchestrator.bench import FAULT_TIMELINE, LEGACY_FAULT_TIMELINE, M7_FAULT_TIMELINE
        from orchestrator.campaign import calibration_cells

        self.spec.update(baseConfig=str(PRODUCTION), purpose="primary", performanceWarmupSeconds=90,
                         calibrationSeed=21)
        self.spec["groups"] = [{"id": "timing", "cells": [
            {"id": "performance"}, {"id": "fault", "fault": {"kind": "targeted"}}]}]
        plan = self.generate()
        for effective in plan["runs"].values():
            config = effective["config"]
            expected = ({"warmup": 90, "measureEnd": 150} if config["fault"]["kind"] == "none" else
                        FAULT_TIMELINE)
            self.assertEqual(effective["timelineSeconds"], expected)
            self.assertEqual(Plan.from_config(config).timeline, expected)
            self.assertEqual(config["workload"]["rampUpSeconds"], 40)
            if config["fault"]["kind"] != "none":
                old_config = copy.deepcopy(config)
                del old_config["workload"]["rampUpSeconds"]
                for timeline in (LEGACY_FAULT_TIMELINE, M7_FAULT_TIMELINE):
                    legacy = dict(effective, config=old_config, timelineSeconds=timeline)
                    self.assertEqual(Plan.from_effective(legacy).effective(effective["image"]), legacy)
                    self.assertNotEqual(config_digest(legacy), config_digest(effective))
        for calibration in calibration_cells(self.spec_path, self.spec, self.spec["groups"][0]):
            self.assertEqual(calibration.timeline, {"warmup": 90, "measureEnd": 150})
        self.spec.pop("performanceWarmupSeconds")
        for effective in self.generate()["runs"].values():
            self.assertEqual(effective["timelineSeconds"]["warmup"], 90)
        self.assertEqual(Plan(PRODUCTION).timeline, {"warmup": 90, "measureEnd": 150})

    def test_resumes_batches_only_and_stops_before_new_attempt(self):
        plan = self.generate()
        run_id = plan["batches"]["batch-002"][0]
        attempt = self.root / "runs" / run_id / "attempt-001"
        attempt.mkdir(parents=True)
        json_write(attempt / "status.json", {"status": "COMPLETED", "correctness": "PASS"})
        json_write(attempt / "config.json", plan["runs"][run_id])
        stop = self.root / "STOP"
        with patch("orchestrator.bench.run") as launch, patch("builtins.print"):
            def completed(*args, **kwargs):
                stop.touch()
                return attempt

            launch.side_effect = completed
            execute(plan, self.root, "batch-002", stop)
            launch.assert_called_once()
            self.assertEqual(config_digest(launch.call_args.args[2])[:20], plan["batches"]["batch-002"][1])
            execute(plan, self.root, "batch-001", stop)
            self.assertEqual(launch.call_count, 1)
        self.assertEqual(status(plan, self.root, "batch-002")[0]["state"], "COMPLETED")

    def test_status_distinguishes_running_failed_and_blocked(self):
        import os
        import time

        plan = self.generate()
        ids = plan["batches"]["batch-001"]
        records = [{"status": "RUNNING", "startedEpochNs": time.time_ns() - 3_000_000_000,
                    "pid": os.getpid(), "processToken": process_token(os.getpid()), "phase": "startup"},
                   {"status": "PROTOCOL_FAILED"}, {"status": "AMBIGUOUS"},
                   {"status": "INFRA_FAILED", "schemaVersion": 2}, {"status": "FAULT_NOT_EXECUTABLE"}]
        for run_id, record in zip(ids, records):
            path = self.root / "runs" / run_id / "attempt-001"
            path.mkdir(parents=True)
            json_write(path / "status.json", record)
        rows = status(plan, self.root, "batch-001")
        self.assertEqual([row["state"] for row in rows], ["RUNNING", "FAILED", "BLOCKED", "PENDING", "FAILED"])
        self.assertGreaterEqual(rows[0]["elapsedSeconds"], 3)
        self.assertEqual(rows[3]["remainingInfrastructureAttempts"], 1)

    def test_selected_calibration_groups_deduplicate_rate_and_fault_variants(self):
        self.spec["baseConfig"] = str(PRODUCTION)
        self.spec["calibrationSeed"] = 25
        self.spec["groups"][0]["protocols"] = ["raft", "wpaxos"]
        second = copy.deepcopy(self.spec["groups"][0]["cells"][0])
        second.update(id="fault", globalRate=11, fault={"kind": "region-crash", "region": "us-east"})
        self.spec["groups"][0]["cells"] = [self.spec["groups"][0]["cells"][0], second]
        json_write(self.spec_path, self.spec)
        with patch("orchestrator.campaign.calibration_host", return_value={}), \
                patch("orchestrator.campaign.calibrate", return_value="result") as calibrate, patch("builtins.print"):
            calibrate_groups(self.spec_path, ["locality"], {}, self.root, None)
        self.assertEqual(calibrate.call_count, 2)
        plans = [entry.args[0] for entry in calibrate.call_args_list]
        self.assertEqual({plan.protocol for plan in plans}, {"raft", "wpaxos"})
        self.assertTrue(all(plan.seed == 25 and plan.kind == "none" for plan in plans))

    def test_fraction_uses_only_matching_validated_capacity_with_retained_evidence(self):
        from orchestrator.calibration import calibration_identity
        from orchestrator.campaign import calibration_capacity, calibration_cells, read_spec

        self.spec["baseConfig"] = str(PRODUCTION)
        self.spec["calibrationSeed"] = 25
        self.spec["groups"] = [{"id": "fraction", "rateFraction": .5, "protocols": ["raft", "wpaxos"],
                               "cells": [{"id": "one"}]}]
        json_write(self.spec_path, self.spec)
        spec = read_spec(self.spec_path)
        policy = {"maxInfrastructureAttempts": 2}
        environment = {"host": "synthetic"}
        with patch("orchestrator.bench.image_identity", return_value=IMAGE), \
                patch("orchestrator.campaign.calibration_host", return_value=environment):
            for base, rate in zip(calibration_cells(self.spec_path, spec, spec["groups"][0]), (40, 31)):
                identity = calibration_identity(base, policy, environment)
                key = config_digest(identity)
                artifact = self.root / "calibration" / key
                artifact.mkdir(parents=True)
                json_write(artifact / "identity.json", identity)
                record = {"status": "VALIDATED", "sustainableOfferedRate": rate, "calibrationIdentity": key}
                rows = []
                trials = [("open-loop-validation", rate, "SUSTAINABLE"),
                          ("open-loop-confirmation", rate, "SUSTAINABLE")]
                if not base.wpaxos:
                    record["failedUpperBound"] = rate + 5
                    trials = [("open-loop-validation", rate + 5, "SUSTAINABLE"),
                              ("open-loop-confirmation", rate + 5, "UNSUSTAINABLE")] + trials
                json_write(artifact / "capacity.json", record)
                for stage, offered, verdict in trials:
                    config = dict(base.config, calibration={"phase": stage, "identity": key},
                                  initialLeader=base.preferred, environmentSeed=base.seed)
                    config.pop("performanceWarmupSeconds")
                    seed = base.seed if stage == "open-loop-validation" else identity["confirmationWorkloadSeed"]
                    config["workload"] = dict(config["workload"], globalRate=offered, seed=seed)
                    effective = Plan.from_config(config).effective(IMAGE)
                    attempt = self.root / "runs" / config_digest(effective)[:20] / "attempt-001"
                    for index in range(len(base.regions)):
                        raw = attempt / f"client-{index}/results/test/operations.csv"
                        raw.parent.mkdir(parents=True)
                        raw.touch()
                    json_write(attempt / "config.json", effective)
                    json_write(attempt / "status.json", {"status": "COMPLETED"})
                    json_write(attempt / "summary.json", {})
                    rows.append({"stage": stage, "attempt": str(attempt), "offeredRate": offered,
                                 "validation": {"classification": verdict}})
                json_write(artifact / "measurements.json", rows)
                self.assertEqual(calibration_capacity(base, self.root, identity)["failedUpperBound"],
                                 record.get("failedUpperBound"))
            plan = generate(self.spec_path, self.root, policy, inspect=lambda image: IMAGE)
            self.assertEqual({e["config"]["workload"]["globalRate"] for e in plan["runs"].values()}, {15})
            self.assertEqual(len(plan["groups"][0]["rateSelection"]["capacities"]), 2)
            raw.unlink()
            with self.assertRaisesRegex(ValueError, "retained calibration evidence"):
                generate(self.spec_path, self.root, policy, inspect=lambda image: IMAGE)

    def test_partial_report_keeps_raw_evidence_and_pairs_only_completed_repetitions(self):
        import csv
        import xml.etree.ElementTree as ET
        from orchestrator.campaign_report import campaign_report

        self.spec["groups"] = [{"id": "small", "protocols": ["raft", "raft-geolm"], "cells": [{"id": "one"}]}]
        plan = self.generate()
        first, second = plan["groups"][0]["cells"][0]["repetitions"]
        raw = {}
        for protocol, run_id in first["runs"].items():
            attempt = self.root / "runs" / run_id / "attempt-001"
            attempt.mkdir(parents=True)
            json_write(attempt / "status.json", {"status": "COMPLETED", "correctness": "PASS"})
            json_write(attempt / "config.json", plan["runs"][run_id])
            regional = [{"region": m["region"], "operation": "all", "schedulerP99LagNs": 1}
                        for m in plan["runs"][run_id]["members"]]
            raw[attempt] = {"generator": {"schedulingHealthy": True, "worstRegionalSchedulerP99LagNs": 1,
                                          "expiredBeforeSend": 0, "missingRegions": [], "capacityRejections": 0},
                            "cohorts": [{"operation": "all", "region": "all", "latency": {"p95Ns": 1000},
                                         "completionThroughputPerSecond": 20 if protocol == "raft" else 23}, *regional],
                            "recovery": {"regions": {"all": {"status": "CENSORED",
                                                              "postHeal": {"status": "CENSORED"}}},
                                         "catchUpMonoNs": {"2": None}}}
        declined = self.root / "runs" / second["runs"]["raft"] / "attempt-001"
        declined.mkdir(parents=True)
        json_write(declined / "status.json", {"status": "PROTOCOL_FAILED", "correctness": "FAIL"})

        output = self.root / "report"
        def retained(path):
            return raw[path], []

        report = campaign_report(plan, self.root, output, summarize_run=retained)
        self.assertEqual(report["state"], "PARTIAL")
        self.assertEqual(report["groups"][0]["completed"], 2)
        pair = report["pairedComparisons"][0]
        self.assertEqual((pair["expectedPairs"], pair["observedPairs"], pair["state"]), (2, 1, "PARTIAL"))
        self.assertEqual(pair["metrics"]["completionThroughputPerSecond"]["delta"]["medianDelta"], 3)
        self.assertEqual(report["treatments"][0]["recovery"]["replicaCatchUp"], {"CENSORED": 1})
        self.assertEqual(report["treatments"][0]["recovery"]["sinceHealing"], {"CENSORED": 1})
        self.assertIn("FAILED", {row["state"] for row in report["runs"]})
        self.assertTrue((declined / "status.json").exists())
        with (output / "runs.csv").open(newline="") as stream:
            self.assertEqual(len(list(csv.DictReader(stream))), 4)
        self.assertIn("svg", ET.parse(output / "throughput.svg").getroot().tag)
        self.assertEqual(campaign_report(plan, self.root, output, summarize_run=retained), report)
        next(iter(raw.values()))["generator"].update(schedulingHealthy=False, worstRegionalSchedulerP99LagNs=5_000_001)
        report = campaign_report(plan, self.root, output, retained)
        self.assertEqual(report["pairedComparisons"][0]["observedPairs"], 0)
        self.assertEqual(report["groups"][0]["excluded"], 1)
        self.assertEqual((output / "throughput.svg").read_text().count("<circle"), 1)

    def test_partial_report_rebuilds_an_observation_from_standard_raw_csv(self):
        plan = self.generate()
        run_id = next(key for key, effective in plan["runs"].items() if effective["config"]["protocol"] == "raft")
        attempt = self.root / "runs" / run_id / "attempt-001"
        client = attempt / "client-0/results/region-east-client-0"
        client.mkdir(parents=True)
        json_write(attempt / "status.json", {"status": "COMPLETED", "correctness": "PASS"})
        json_write(attempt / "config.json", plan["runs"][run_id])
        json_write(attempt / "env.json", {"startMonoNs": 0})
        json_write(attempt / "node-progress.json", [])
        json_write(client / "config.yaml", {"region": "east-asia"})
        (client / "operations.csv").write_text(
            "scheduled_ns,terminal_ns,outcome,attempts,operation,scheduler_lag_ns,latency_ns\n"
            "4000000000,4200000000,SUCCESS,1,GET,0,200000000\n")
        (client / "traffic.csv").write_text("observed_ns,kind,framed_bytes\n")
        from orchestrator.campaign_report import campaign_report
        report = campaign_report(plan, self.root, self.root / "report")
        row = next(row for row in report["runs"] if row["id"] == run_id)
        self.assertEqual(row["measurement"]["p95LatencyMs"], 200)
        self.assertEqual(row["generatorScheduling"], "INSUFFICIENT_EVIDENCE")
        self.assertEqual(report["groups"][0]["excluded"], 1)
        self.assertEqual(report["state"], "PARTIAL")
        self.assertEqual(report["groups"][0]["completed"], 1)

    def test_primary_unknown_can_be_rechecked_without_repeating_the_run(self):
        from orchestrator.bench import attempt_status

        effective = next(iter(self.generate()["runs"].values()))
        run_id = config_digest(effective)[:20]
        attempt = self.root / "runs" / run_id / "attempt-001"
        checks = attempt / "correctness-rechecks"
        checks.mkdir(parents=True)
        json_write(attempt / "config.json", effective)
        json_write(attempt / "status.json", {"status": "COMPLETED", "correctness": "UNKNOWN"})
        json_write(attempt / "correctness.json", {"status": "UNKNOWN", "historySha256": "archive"})
        self.assertEqual(attempt_status(self.root, run_id, effective, 2, require_pass=True)["state"], "BLOCKED")
        json_write(checks / "unrelated.json", {"status": "PASS", "historySha256": "different"})
        self.assertEqual(attempt_status(self.root, run_id, effective, 2, require_pass=True)["state"], "BLOCKED")
        json_write(checks / "passing.json", {"status": "PASS", "historySha256": "archive"})
        state = attempt_status(self.root, run_id, effective, 2, require_pass=True)
        self.assertEqual(state["state"], "COMPLETED")
        self.assertEqual(state["completed"]["recheck"]["evidence"], "correctness-rechecks/passing.json")

    def test_wpaxos_phase_two_default_preserves_legacy_effective_identity(self):
        from orchestrator.calibration import trial_conditions
        base = json.loads(Path("configurations/experiments/readiness-t1.json").read_text())
        config = dict(base, protocol="wpaxos", requireInitialLeader=False)
        for extra in ({}, {"primaryCampaign": "test", "performanceWarmupSeconds": 90,
                          "workload": dict(base["workload"], rampUpSeconds=40)},
                      {"calibration": {"phase": "open-loop-validation"}}):
            current = Plan.from_config(config | extra).effective(IMAGE)
            self.assertEqual(current["wpaxos"]["phaseTwo"], {"strategy": "EARLY_FALLBACK", "fallbackMs": 711})
            self.assertEqual(Plan.from_effective(current).effective(IMAGE), current)
            legacy = copy.deepcopy(current)
            del legacy["wpaxos"]["phaseTwo"]
            self.assertEqual(Plan.from_effective(legacy).effective(IMAGE), legacy)
            self.assertNotEqual(trial_conditions(legacy), trial_conditions(current))
        smoke = Plan(SMOKE, {"protocol": "wpaxos", "nodeLimits": dict(base["nodeLimits"])})
        self.assertEqual(smoke.wpaxos_config["phaseTwo"]["fallbackMs"], 3 * smoke.timers["heartbeat"])

    def test_wpaxos_phase_two_diagnostics_are_balanced_checked_and_separate(self):
        from orchestrator.bench import FAULT_TIMELINE, render

        def diagnostic(suffix):
            path = Path(f"configurations/experiments/m8-wpaxos-phase2{suffix}.json")
            draft = generate(path, self.root, inspect=lambda image: IMAGE)
            write_new(self.spec_path, draft)
            plan = freeze(self.spec_path, inspect=lambda image: IMAGE)
            self.spec_path.unlink()
            self.assertTrue(plan["requireCorrectnessPass"])
            self.assertTrue(all(row["state"] == "PENDING" for row in status(plan, self.root)))
            return plan

        main = diagnostic("")
        extended = diagnostic("-extended")
        self.assertEqual(len(main["runs"].keys() | extended["runs"].keys()), 20)
        delays = {"EXISTING": 2365, "EARLY_FALLBACK": 711, "IMMEDIATE_BROADCAST": 0}
        entries = [main["runs"][key] for key in main["batches"]["batch-001"]]
        self.assertEqual(len(entries), 18)
        for start in (0, 6, 12):
            block = entries[start:start + 6]
            for fault in ("none", "region-crash"):
                rows = [e for e in block if e["config"]["fault"]["kind"] == fault]
                self.assertEqual({e["wpaxos"]["phaseTwo"]["strategy"] for e in rows}, set(delays))
                self.assertEqual({e["config"]["workload"]["seed"] for e in rows}, {101, 203, 307})

        matched = {}
        for e in entries:
            c = e["config"]
            strategy = c["wpaxosPhaseTwoStrategy"]
            self.assertEqual(e["wpaxos"]["phaseTwo"], {"strategy": strategy, "fallbackMs": delays[strategy]})
            self.assertEqual(c["workload"]["globalRate"], 22)
            fault = c["fault"]["kind"]
            if fault == "region-crash":
                self.assertEqual(c["fault"]["region"], "us-east")
                self.assertEqual(e["timelineSeconds"], FAULT_TIMELINE)
            else:
                self.assertEqual(e["timelineSeconds"], {"warmup": 90, "measureEnd": 150})
            key = (fault, c["workload"]["seed"])
            common = copy.deepcopy(e)
            del common["config"]["wpaxosPhaseTwoStrategy"], common["wpaxos"]["phaseTwo"]
            self.assertEqual(matched.setdefault(key, common), common)

        self.assertEqual({e["config"]["workload"]["seed"] for e in extended["runs"].values()}, {101, 307})
        for e in extended["runs"].values():
            self.assertEqual(e["timelineSeconds"], dict(FAULT_TIMELINE, measureEnd=380, cooldownEnd=390))
            self.assertEqual(e["wpaxos"]["phaseTwo"]["strategy"], "EXISTING")
            self.assertEqual(e["config"]["fault"], {"kind": "region-crash", "region": "us-east"})
        render(Plan.from_effective(entries[0]), self.root)
        node = json.loads((self.root / "node-11/node.json").read_text())
        self.assertEqual(node["wpaxos"]["phaseTwo"], entries[0]["wpaxos"]["phaseTwo"])
        for override in ({"wpaxosPhaseTwoStrategy": "UNKNOWN"}, {"primaryCampaign": "test"},
                         {"calibration": {"phase": "open-loop-validation"}}):
            with self.assertRaises(ValueError):
                Plan.from_config(entries[0]["config"] | override)

    def test_preliminary_s1_is_a_checked_fixed_rate_pilot_with_complete_blocks(self):
        path = Path("configurations/experiments/m8-preliminary-s1.json")
        plan = generate(path, self.root, inspect=lambda image: IMAGE)
        self.assertEqual((plan["purpose"], plan["suiteOrder"], len(plan["runs"])), ("pilot", ["S1"], 60))
        self.assertEqual([len(batch) for batch in plan["batches"].values()], [25, 25, 10])
        blocks = set()
        leaders = {}
        for batch in plan["batches"].values():
            for start in range(0, len(batch), 5):
                block = [plan["runs"][key] for key in batch[start:start + 5]]
                self.assertEqual({row["config"]["protocol"] for row in block}, set(PROTOCOLS))
                work = block[0]["config"]["workload"]
                blocks.add((work["globalRate"], work["seed"]))
                for row in block:
                    config = row["config"]
                    self.assertEqual(config["image"], "geoconsensus:m8-preliminary")
                    self.assertTrue(config["checkHistory"])
                    self.assertNotIn("primaryCampaign", config)
                    self.assertEqual(config["workload"], work)
                    self.assertEqual(work["rampUpSeconds"], 40)
                    self.assertEqual(row["timelineSeconds"], {"warmup": 90, "measureEnd": 150})
                    if config["protocol"] == "wpaxos":
                        self.assertEqual(config["wpaxosOwnershipPolicy"], "lazy")
                        self.assertIsNone(row["requestedInitialLeader"])
                    else:
                        self.assertTrue(config["requireInitialLeader"])
                        leader = row["requestedInitialLeader"]
                        placement = (leader, row["members"][leader]["region"])
                        self.assertEqual(leaders.setdefault(work["seed"], placement), placement)
        self.assertEqual(blocks, {(rate, seed) for rate in (22, 44, 64, 90) for seed in (101, 203, 307)})
        self.assertEqual(len({region for _, region in leaders.values()}), 3)
        with self.assertRaisesRegex(ValueError, "Freeze"):
            execute(plan, self.root, "batch-001", None)
        draft = self.root / "draft.json"
        write_new(draft, plan)
        frozen = freeze(draft, inspect=lambda image: IMAGE)
        first = frozen["batches"]["batch-001"][0]
        attempt = self.root / "runs" / first / "attempt-001"
        attempt.mkdir(parents=True)
        json_write(attempt / "config.json", frozen["runs"][first])
        json_write(attempt / "status.json", {"status": "COMPLETED", "correctness": "UNKNOWN"})
        self.assertEqual(status(frozen, self.root)[0]["state"], "BLOCKED")

    def test_readiness_spec_has_725_scheduled_slots_and_50_calibration_cells(self):
        from orchestrator.campaign import calibration_cells, read_spec
        path = Path("configurations/experiments/readiness-campaign.json")
        spec = read_spec(path)
        maxima = [9 if group.get("capacityGrid") else len(group["cells"]) for group in spec["groups"]]
        self.assertEqual([cells * 25 for cells in maxima], [225, 100, 75, 75, 75, 175])
        configs = {config_digest(plan.config) for group in spec["groups"]
                   for plan in calibration_cells(path, spec, group)}
        self.assertEqual(len(configs), 50)
        self.assertEqual(spec["batchSize"], 25)

    def test_production_geolm_identity_survives_json_round_trip(self):
        self.spec["baseConfig"] = str(PRODUCTION)
        self.spec["groups"] = [{"id": "geolm", "protocols": ["raft-geolm"], "cells": [{"id": "one"}]}]
        generated = self.generate()
        draft = self.root / "production-geolm.json"
        write_new(draft, generated)
        self.assertEqual(read_plan(draft), generated)
        self.assertEqual(freeze(draft, inspect=lambda image: IMAGE)["runs"], generated["runs"])

    def test_grid_keeps_capacity_anchors_and_does_not_merge_across_bounds(self):
        from orchestrator.campaign import shared_grid
        records = {name: {"protocol": name, "passing": rate, "failedUpperBound": upper}
                   for name, rate, upper in zip(PROTOCOLS, (100, 104, 120, 122, 214),
                                                (106, 112, None, 130, None))}
        grid = shared_grid(records)
        self.assertEqual(grid["rates"], [25, 50, 100, 104, 107, 120, 122, 214, 268])
        self.assertTrue(all(item["decision"] == "retained" for item in grid["candidates"]))
        records["raft"]["failedUpperBound"] = None
        records["raft-geolm"]["passing"] = 109
        merged = shared_grid(records)
        half = next(item for item in merged["candidates"] if item["candidate"] == "maximum-half")
        self.assertEqual((half["decision"], half["keptRate"]), ("nearby", 109))
        self.assertIn(100, merged["rates"])
        self.assertIn(109, merged["rates"])

    def test_suite_order_blocks_later_suites_until_first_is_complete(self):
        self.spec["suiteOrder"] = ["S1", "S2"]
        self.spec["groups"][1]["cells"][0]["globalRate"] = 22
        for group, suite in zip(self.spec["groups"], self.spec["suiteOrder"]):
            group["suite"] = suite
        plan = self.generate()
        first = [row for row in list_batches(plan, self.root, "S1")]
        self.assertTrue(first and all(row["suite"] == "S1" for row in first))
        with self.assertRaisesRegex(ValueError, "Complete S1"):
            execute(plan, self.root, None, None, suite="S2")

    def test_s1_curve_lists_every_repetition_and_preserves_partial_eligibility(self):
        from orchestrator.campaign_report import campaign_report
        self.spec["suiteOrder"] = ["S1"]
        self.spec["groups"] = [{"id": "performance", "suite": "S1", "protocols": ["raft", "raft-geolm"],
                               "cells": [{"id": "lower", "globalRate": 10}, {"id": "upper", "globalRate": 20}]}]
        plan = self.generate()
        first = next(iter(plan["runs"]))
        attempt = self.root / "runs" / first / "attempt-001"
        attempt.mkdir(parents=True)
        json_write(attempt / "status.json", {"status": "COMPLETED", "correctness": "PASS"})
        json_write(attempt / "config.json", plan["runs"][first])
        def summarize_run(path):
            return {"cohorts": [{"operation": "all", "region": "all", "latency": {"p95Ns": 1000},
                                 "successRate": .5, "completionThroughputPerSecond": 5}]}, []

        output = self.root / "report"
        self.assertEqual(campaign_report(plan, self.root, output, summarize_run)["state"], "PARTIAL")
        table = (output / "latency-throughput.csv").read_text()
        self.assertEqual(len(table.splitlines()), 9)
        self.assertIn("successRate", table.splitlines()[0])
        self.assertIn("Partial observations", (output / "latency-throughput.svg").read_text())
        self.assertNotIn("<circle", (output / "latency-throughput.svg").read_text())

        def overloaded(path):
            summary, _ = summarize_run(path)
            summary["generator"] = {"schedulingHealthy": True, "healthy": False, "capacityRejections": 2,
                                    "worstRegionalSchedulerP99LagNs": 5_000_000, "expiredBeforeSend": 0,
                                    "missingRegions": []}
            summary["serviceObservation"] = "CLIENT_OUTSTANDING_LIMIT"
            summary["cohorts"].extend({"region": m["region"], "operation": "all", "schedulerP99LagNs": 5_000_000}
                                      for m in plan["runs"][first]["members"])
            return summary, []

        report = campaign_report(plan, self.root, output, overloaded)
        self.assertEqual(report["groups"][0]["eligible"], 1)
        self.assertIn("CLIENT_OUTSTANDING_LIMIT", (output / "latency-throughput.csv").read_text())
        self.assertEqual((output / "latency-throughput.svg").read_text().count("<circle"), 3)
        summary, _ = overloaded(attempt)
        summary["generator"].update(schedulingHealthy=False, worstRegionalSchedulerP99LagNs=5_000_001)
        report = campaign_report(plan, self.root, output, lambda path: (summary, []))
        row = next(r for r in report["runs"] if r["id"] == first)
        self.assertEqual(row["exclusionReason"], "GENERATOR_SCHEDULING_LIMIT")
        self.assertTrue(row["executionCompleted"] and row["correctnessEligible"])
        self.assertEqual(row["state"], "COMPLETED")
        self.assertNotIn("<circle", (output / "latency-throughput.svg").read_text())
        json_write(attempt / "status.json", {"status": "COMPLETED", "correctness": "UNKNOWN"})
        self.assertEqual(campaign_report(plan, self.root, output, overloaded)["groups"][0]["eligible"], 0)
