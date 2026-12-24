import copy
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from orchestrator.bench import PROTOCOLS, config_digest, json_write, process_token
from orchestrator.campaign import (calibrate_groups, execute, freeze, generate, list_batches, read_plan, status, write_new)


IMAGE = {"id": "sha256:example", "digests": [], "commit": "test"}
SMOKE = Path("configurations/experiments/raft-smoke.json").resolve()
PRODUCTION = Path("configurations/experiments/raft-t1-pilot.json").resolve()


class CampaignTests(unittest.TestCase):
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
                             ("owner-crash" if wpaxos else "leader-crash"))
        with self.assertRaisesRegex(ValueError, "Freeze"):
            execute(plan, self.root, "batch-001", None)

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

    def test_resumes_batches_only_and_stops_before_new_attempt(self):
        plan = self.generate()
        run_id = plan["batches"]["batch-002"][0]
        attempt = self.root / "runs" / run_id / "attempt-001"
        attempt.mkdir(parents=True)
        json_write(attempt / "status.json", {"status": "COMPLETED", "correctness": "PASS"})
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
