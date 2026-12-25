import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from orchestrator.checker import check_records, check_run, read_history


def put(seq, start, end, value):
    return dict(client="client", sequence=seq, key="key-0", operation="PUT",
                outcome="INDETERMINATE" if end is None else "SUCCESS", inputValueId=value,
                outputValueId=None, invocationNs=start, responseNs=end)


def get(seq, start, end, value, key="key-0"):
    return dict(client="client", sequence=seq, key=key, operation="GET",
                outcome="INDETERMINATE" if end is None else "SUCCESS", inputValueId=None,
                outputValueId=value, invocationNs=start, responseNs=end)


def raw_attempt(directory):
    client = directory / "client-east"
    journal = client / "results/region-east-client-0"
    journal.mkdir(parents=True)
    (client / "client.json").write_text("{}\n")
    (journal / "config.yaml").write_text('{"region":"east","runId":"test","incarnation":0}\n')
    (journal / "run.properties").write_text("startEpochMillis=1\nstartMonotonicNanos=100\n")
    (directory / "env.json").write_text(json.dumps({
        "clockBracketsNs": [[[99, 100, 101]], [[109, 110, 111]]], "startEpochMillis": 1, "startMonoNs": 100,
    }))
    (journal / "operations.csv").write_text(
        "sequence,operation,key,input_value_id,scheduled_ns,first_send_ns,terminal_ns,attempts,outcome,output_value_id\n"
        "0,PUT,key-0,write:1,0,1,12,2,INDETERMINATE,\n"
        "1,GET,key-0,,13,13,14,1,SUCCESS,genesis:0\n"
        "2,GET,key-0,,19,19,20,1,SUCCESS,write:1\n"
    )
    (journal / "attempts.csv").write_text(
        "sequence,attempt,node,sent_ns,completed_ns,status,late,output_value_id\n"
        "0,1,0,1,,STARTED,false,\n"
        "0,1,0,1,5,DEADLINE_EXCEEDED,false,\n"
        "0,2,1,8,,STARTED,false,\n"
        "1,1,0,13,,STARTED,false,\n"
        "1,1,0,13,14,OK,false,genesis:0\n"
        "0,2,1,8,18,OK,true,\n"
        "2,1,1,19,,STARTED,false,\n"
        "2,1,1,19,20,OK,false,write:1\n"
    )
    return client


class CheckerTests(unittest.TestCase):
    def test_overlap_can_linearize_against_completion_order(self):
        result = check_records([put(1, 0, 10, "write:1"), get(2, 1, 5, "write:1"),
                                put(3, 6, 8, "write:3"), get(4, 4, 5, "genesis:9", key="key-9")])
        self.assertEqual((result["status"], result["keys"]), ("PASS", 2))
        self.assertEqual(result["engine"], "porcupine")
        self.assertTrue(result["engineVersion"].startswith("v"))

    def test_reads_cannot_see_future_or_overwritten_writes(self):
        for rows in ([get(1, 0, 2, "write:2"), put(2, 3, 4, "write:2")],
                     [put(1, 0, 1, "write:1"), put(2, 2, 3, "write:2"), get(3, 4, 5, "write:1")]):
            with self.subTest(rows=rows):
                result = check_records(rows)
                self.assertEqual((result["status"], result["key"]), ("FAIL", "key-0"))
                self.assertIn("client/1", result["operations"])

    def test_pending_write_can_take_effect_after_client_timeout_or_be_omitted(self):
        pending = dict(put(1, 0, None, "write:1"), localTerminalNs=5)
        rows = [pending, put(2, 10, 11, "write:2"), get(3, 12, 13, "write:2"),
                get(4, 14, 15, "write:1"), put(5, 0, None, "write:5"), get(6, 12, None, None)]
        self.assertEqual(check_records(rows, max_operations=4)["status"], "PASS")

    def test_pending_write_cannot_take_effect_twice(self):
        rows = [put(1, 0, None, "write:1"), get(2, 1, 2, "write:1"),
                put(3, 3, 4, "write:3"), get(4, 5, 6, "write:1")]
        self.assertEqual(check_records(rows)["status"], "FAIL")

    def test_rejects_repeated_logical_identity_and_reused_write_value(self):
        for second in (get(1, 3, 4, "write:1"), put(2, 3, 4, "write:1")):
            with self.subTest(second=second):
                self.assertEqual(check_records([put(1, 1, 2, "write:1"), second])["status"], "UNKNOWN")

    def test_retries_and_late_results_keep_the_original_call_and_actual_response(self):
        with TemporaryDirectory() as tmp:
            directory = Path(tmp)
            raw_attempt(directory)
            rows = list(read_history(directory))
            self.assertEqual(len(rows), 3)
            self.assertEqual((rows[0]["invocationNs"], rows[0]["localTerminalNs"], rows[0]["responseNs"]),
                             (101, 112, 118))
            self.assertEqual(check_records(rows)["status"], "PASS")
            rows[-1]["outputValueId"] = "genesis:0"
            self.assertEqual(check_records(rows)["status"], "FAIL")

    def test_timeout_without_success_remains_pending(self):
        with TemporaryDirectory() as tmp:
            directory = Path(tmp)
            client = raw_attempt(directory)
            attempts = client / "results/region-east-client-0/attempts.csv"
            attempts.write_text(attempts.read_text().replace("0,2,1,8,18,OK,true,", "0,2,1,8,18,CANCELLED,true,"))
            rows = list(read_history(directory))
            self.assertIsNone(rows[0]["responseNs"])
            self.assertEqual(check_records(rows)["status"], "PASS")

    def test_definite_rejection_requires_attempt_evidence_and_uses_its_response_time(self):
        with TemporaryDirectory() as tmp:
            directory = Path(tmp)
            client = raw_attempt(directory)
            journal = client / "results/region-east-client-0"
            operations = journal / "operations.csv"
            operations.write_text(operations.read_text().replace("INDETERMINATE", "DEFINITE_FAILURE"))
            attempts = journal / "attempts.csv"
            attempts.write_text(attempts.read_text().replace("0,2,1,8,18,OK,true,", "0,2,1,8,10,ABORTED,false,"))
            with self.assertRaisesRegex(ValueError, "lacks definitive attempt responses"):
                list(read_history(directory))
            attempts.write_text(attempts.read_text().replace("DEADLINE_EXCEEDED", "ABORTED"))
            rows = list(read_history(directory))
            self.assertEqual((rows[0]["localTerminalNs"], rows[0]["responseNs"]), (112, 110))
            self.assertEqual(check_records(rows)["status"], "FAIL")

    def test_offline_rechecks_relax_limits_and_preserve_verdicts_and_archive(self):
        with TemporaryDirectory() as tmp:
            directory = Path(tmp)
            client = raw_attempt(directory)
            original = directory / "correctness.json"
            legacy = '{"status":"PASS"}\n'
            original.write_text(legacy)
            bounded = check_run(directory, recheck=True, max_operations=1)
            self.assertEqual(bounded["status"], "UNKNOWN")
            bounded_evidence = directory / bounded["evidence"]
            bounded_bytes = bounded_evidence.read_bytes()
            archive = directory / "history.jsonl.zst"
            raw_archive = archive.read_bytes()
            client.rename(directory / "raw-client")
            rechecked = check_run(directory, recheck=True, max_operations=3)
            self.assertEqual(rechecked["status"], "PASS")
            self.assertEqual(rechecked["engine"], "porcupine")
            self.assertEqual(rechecked["historySha256"], bounded["historySha256"])
            self.assertNotEqual(bounded["evidence"], rechecked["evidence"])
            self.assertEqual(original.read_text(), legacy)
            self.assertEqual(archive.read_bytes(), raw_archive)
            self.assertEqual(bounded_evidence.read_bytes(), bounded_bytes)

    def test_retained_history_cannot_use_an_out_of_keyspace_key(self):
        import json
        with TemporaryDirectory() as tmp:
            directory = Path(tmp)
            client = raw_attempt(directory)
            operations = client / "results/region-east-client-0/operations.csv"
            operations.write_text(operations.read_text().replace(",key-0,", ",key-1,"))
            (directory / "config.json").write_text(json.dumps({"config": {"workload": {"keys": 1}}}))
            result = check_run(directory)
            self.assertEqual(result["status"], "UNKNOWN")
            self.assertIn("outside the configured keyspace", result["reason"])

    def test_not_checked_keeps_history_collection_optional(self):
        with TemporaryDirectory() as tmp:
            directory = Path(tmp)
            self.assertEqual(check_run(directory, enabled=False)["status"], "NOT_CHECKED")
            self.assertFalse((directory / "history.jsonl.zst").exists())
