from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from zipfile import ZipFile

from orchestrator.evidence import export
from orchestrator.session import execution, list_sessions, mark, record_attempt, record_calibration, record_reuse


class EvidenceExportTests(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)
        self.results = self.directory / "results"
        self.run = "runs/selected"
        self.complete = f"{self.run}/attempt-002"
        self.failed = f"{self.run}/attempt-001"
        self.log = " replica WARN restart\n replica INFO raft_progress term=1\n"
        self.put(f"{self.complete}/status.json", {"status": "COMPLETED"})
        self.put(f"{self.complete}/config.json", {"config": {"protocol": "raft", "topology": "T1"}})
        self.put(f"{self.complete}/node-progress.json", [])
        self.put(f"{self.complete}/compose.log", self.log)
        self.put(f"{self.complete}/node-0/data/raft.wal", "excluded")
        self.put(f"{self.complete}/node-0/data/wpaxos-frontier.json", {})
        self.put(f"{self.complete}/client-0/results/region-0-client-0/attempts.csv", "request_id\n1\n")
        self.put(f"{self.complete}/correctness-rechecks/passed.json", {"status": "PASS"})
        self.put(f"{self.failed}/status.json", {"status": "INFRA_FAILED"})
        self.put(f"{self.failed}/compose.log", self.log)
        self.put("runs/unselected/attempt-001/status.json", {"status": "INTERRUPTED"})
        self.put("plan.json", {"kind": "experiment-plan", "runs": {"selected": {}}})

    def put(self, relative, value):
        path = self.results / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(value if isinstance(value, str) else json.dumps(value))

    def test_selected_calibration_includes_source_trials_failed_attempts_and_qualification(self):
        self.put("calibration/new/reuse.json", {"originalIdentity": "old"})
        self.put("calibration/old/measurements.json", [{"attempt": "/former/root/runs/selected/attempt-002"}])
        audits = self.directory / "qualifications"
        (audits / "audit1").mkdir(parents=True)
        (audits / "audit1/audit.json").write_text('{"status":"PASS"}')
        (audits / "audit1/ping-0-1.log").write_text("ping samples")
        (self.results / "network-audits").symlink_to(audits)
        self.put(f"{self.complete}/env.json", {"networkQualification": {"path": "/former/root/audit1/audit.json"}})

        output = self.directory / "review.zip"
        self.assertEqual(export(self.results, output, calibrations=["new"]), 2)
        with ZipFile(output) as archive:
            names = archive.namelist()
            for item in ("plan.json", "calibration/new/reuse.json", "calibration/old/measurements.json",
                         "network-audits/audit1/audit.json", f"{self.complete}/correctness-rechecks/passed.json",
                         f"{self.complete}/node-0/data/wpaxos-frontier.json",
                         f"{self.complete}/client-0/results/region-0-client-0/attempts.csv"):
                self.assertIn(item, names)
            self.assertFalse(any("unselected" in name or name.endswith((".wal", "ping-0-1.log")) for name in names))
            self.assertEqual(archive.read(f"{self.failed}/compose.log").decode(), self.log)
            self.assertNotIn(b"raft_progress", archive.read(f"{self.complete}/compose.log"))
            self.assertIn(b"INFRA_FAILED", archive.read("_export/attempt-inventory.csv"))
            self.assertIn(b"history.jsonl.zst", archive.read("_export/missing-artifacts.csv"))
            manifest = archive.read("_export/SHA256SUMS").decode().splitlines()
            self.assertEqual(len(manifest), len(names) - 1)
            for line in manifest:
                digest, name = line.split("  ", 1)
                self.assertEqual(digest, sha256(archive.read(name)).hexdigest())
        self.assertEqual((self.results / self.complete / "compose.log").read_text(), self.log)
        with self.assertRaises(FileExistsError):
            export(self.results, output)

    def test_full_export_preserves_original_log_and_interrupted_attempt(self):
        output = self.directory / "full.zip"
        self.assertEqual(export(self.results, output, full_logs=True), 3)
        with ZipFile(output) as archive:
            self.assertEqual(archive.read(f"{self.complete}/compose.log").decode(), self.log)
            self.assertIn(b"INTERRUPTED", archive.read("_export/attempt-inventory.csv"))
        with self.assertRaisesRegex(ValueError, "Unknown run"):
            export(self.results, self.directory / "missing.zip", runs=["unknown"])
        self.assertFalse((self.directory / "missing.zip").exists())

    def test_phase_two_session_preserves_structured_events_and_excludes_other_attempts(self):
        from orchestrator.bench import wpaxos_phase_two_events

        logs = (' INFO wpaxos_phase2 event="behind" mono="22" node="11" key="12" applied="3" required="4"\n'
                ' INFO wpaxos_phase2 event="expand" mono="11" node="2" key="12" elapsedNs="733000000"\n')
        events = wpaxos_phase_two_events(logs)
        self.assertEqual(events[0]["elapsedNs"], 733000000)
        self.assertEqual(events[1]["node"], 11)
        self.put(f"{self.complete}/compose.log", logs)
        self.put(f"{self.complete}/wpaxos-phase2.json", events)
        with execution(self.results, "resume", self.results / "plan.json"):
            record_attempt(self.results / self.complete)
        output = self.directory / "phase-two.zip"
        export(self.results, output, sessions=[list_sessions(self.results)[0]["id"]])
        with ZipFile(output) as archive:
            self.assertEqual(json.loads(archive.read(f"{self.complete}/wpaxos-phase2.json")), events)
            self.assertNotIn(b"wpaxos_phase2", archive.read(f"{self.complete}/compose.log"))
            self.assertNotIn(f"{self.failed}/compose.log", archive.namelist())

    def test_sessions_select_exact_new_attempts_and_keep_reuse_references(self):
        self.put("calibration/cell/identity.json", {})
        self.put("calibration/cell/policy.json", {})
        self.put("calibration/cell/measurements.json", [])
        self.put("calibration/cell/capacity.json", {})
        self.put("calibration/cell/tooling-test.json", {})
        self.put("calibration/source/identity.json", {})
        self.put("calibration/source/policy.json", {})
        self.put("calibration/unrelated/identity.json", {})
        config = self.results / "plan.json"
        with execution(self.results, "calibrate", config):
            record_attempt(self.results / self.complete)
            record_reuse(self.results / self.failed, {"validation": {"classification": "UNSUSTAINABLE"},
                                                     "approval": "source"})
            record_calibration("cell", status="PAUSED", tooling="tooling-test.json", trial={"offeredRate": 27},
                               approval={"originalIdentity": "source", "mode": "trials", "reason": "matched control"})
            mark("PAUSED")
        first = list_sessions(self.results)[0]
        self.assertEqual((first["status"], first["attempts"], first["reused"]), ("PAUSED", 1, 1))

        with execution(self.results, "resume", config):
            record_attempt(self.results / "runs/unselected/attempt-001")
            record_reuse(self.results / self.complete)
            record_attempt(self.results / "runs/absent/attempt-001")
        second = next(row for row in list_sessions(self.results) if row["action"] == "resume")

        output = self.directory / "session.zip"
        identifiers = [first["id"], second["id"]]
        self.assertEqual(export(self.results, output, sessions=identifiers), 2)
        with ZipFile(output) as archive:
            names = archive.namelist()
            self.assertIn(f"{self.complete}/status.json", names)
            self.assertIn("calibration/cell/identity.json", names)
            self.assertIn("calibration/cell/tooling-test.json", names)
            self.assertIn("calibration/cell/capacity.json", names)
            self.assertIn("calibration/cell/measurements.json", names)
            self.assertIn("calibration/source/identity.json", names)
            self.assertNotIn("calibration/unrelated/identity.json", names)
            self.assertNotIn(f"{self.failed}/status.json", names)
            excluded = archive.read("_export/excluded-historical-attempts.csv")
            self.assertIn(self.failed.encode(), excluded)
            self.assertNotIn(self.complete.encode(), excluded)
            self.assertIn(b"runs/absent/attempt-001", archive.read("_export/missing-artifacts.csv"))
            manifest = archive.read(f"sessions/{first['id']}.json")
            self.assertIn(b"UNSUSTAINABLE", manifest)
            self.assertIn(b'"offeredRate": 27', manifest)
            self.assertIn(b"matched control", manifest)
        output = self.directory / "session-full.zip"
        self.assertEqual(export(self.results, output, sessions=identifiers, include_reused=True), 3)
        with ZipFile(output) as archive:
            self.assertIn(f"{self.failed}/status.json", archive.namelist())
