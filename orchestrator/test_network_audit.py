import unittest

from orchestrator.network import Link
from orchestrator.network_audit import loss_interval, representative_pairs, summarize_probe


class NetworkAuditTests(unittest.TestCase):
    def test_zero_observed_loss_does_not_establish_a_low_loss_tolerance(self):
        low, high = loss_interval(20, 0, .95)
        self.assertEqual(low, 0)
        self.assertAlmostEqual(high, .161125, places=5)
        self.assertLess(loss_interval(20_000, 0, .95)[1], .0002)

    def test_detects_reordered_and_duplicate_replies_without_double_counting(self):
        output = """64 bytes from 10.1.0.2: icmp_seq=2 ttl=64 time=11.0 ms
64 bytes from 10.1.0.2: icmp_seq=1 ttl=64 time=9.0 ms
64 bytes from 10.1.0.2: icmp_seq=2 ttl=64 time=11.2 ms (DUP!)
3 packets transmitted, 2 received, +1 duplicates, 33.333% packet loss
"""
        report = summarize_probe(output, Link(10, 1, .05), {
            "packets": 3, "confidence": .95, "maxLossError": .01,
            "jitterAbsoluteToleranceMs": .1, "jitterRelativeTolerance": .1})
        self.assertEqual(report["medianRttMs"], 10)
        self.assertEqual(report["rttStddevMs"], 1)
        self.assertEqual(report["duplicates"], 1)
        self.assertEqual(report["outOfOrderReplies"], 1)
        self.assertEqual(report["checks"]["duplicateReplies"], "FAIL")

    def test_out_of_order_replies_do_not_fail_qualification(self):
        output = """64 bytes from 10.1.0.2: icmp_seq=2 ttl=64 time=11.0 ms
64 bytes from 10.1.0.2: icmp_seq=1 ttl=64 time=9.0 ms
2 packets transmitted, 2 received, 0% packet loss
"""
        report = summarize_probe(output, Link(10, 1, 0), {
            "packets": 2, "confidence": .95, "maxLossError": .7,
            "jitterAbsoluteToleranceMs": .1, "jitterRelativeTolerance": .1})
        self.assertEqual(report["outOfOrderReplies"], 1)
        self.assertEqual(set(report["checks"].values()), {"PASS"})

    def test_an_incomplete_ping_run_is_infrastructure_failure(self):
        with self.assertRaisesRegex(ValueError, "Only 20 of 1600"):
            summarize_probe("20 packets transmitted, 0 received", Link(10, 1, 0), {"packets": 1600})

    def test_covers_inter_region_directions_and_available_intra_region_links(self):
        def member(node, region):
            return {"id": node, "region": region}

        members = [member(0, "east"), member(1, "east"), member(2, "west"), member(3, "west")]
        self.assertEqual({(a["id"], b["id"]) for a, b in representative_pairs(members)},
                         {(0, 1), (1, 0), (0, 2), (2, 0), (2, 3), (3, 2)})


class QualificationReuseTests(unittest.TestCase):
    def test_requires_matching_latest_pass_and_unchanged_rules(self):
        import json
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from orchestrator.bench import QualificationRequired, find_qualification, sha

        evidence = {"0": {"classes": ["htb rate 10Gbit"], "filters": [], "seedSupported": False,
                          "qdiscs": [{"handle": "1:", "kind": "htb", "options": {"direct_packets_stat": 1}}]}}
        key = {"bootId": "boot", "networkSha256": "manifest", "ceilingMbit": 10000}
        with TemporaryDirectory() as tmp:
            root = Path(tmp)

            def save(name, status):
                path = root / "network-audits" / name / "audit.json"
                path.parent.mkdir(parents=True)
                path.write_text(json.dumps({"status": status, "qualificationKey": key, "qdiscsBefore": evidence}))
                return path

            with self.assertRaises(RuntimeError):
                find_qualification(root, key, evidence)
            passing = save("aaa-20261223T010000", "PASS")
            self.assertEqual(find_qualification(root, dict(key, containerTc=None))["path"], str(passing))
            runtime = json.loads(json.dumps(evidence))
            runtime["0"]["qdiscs"][0]["options"]["direct_packets_stat"] = 20
            self.assertEqual(find_qualification(root, key, runtime), {"path": str(passing), "sha256": sha(passing)})
            for change in ({"bootId": "new boot"}, {"networkSha256": "different"}, {"ceilingMbit": 1000}):
                with self.assertRaises(RuntimeError):
                    find_qualification(root, dict(key, **change), evidence)
            runtime["0"]["classes"] = ["htb rate 1Gbit"]
            with self.assertRaises(RuntimeError):
                find_qualification(root, key, runtime)
            save("000-20261223T020000", "FAIL")
            with self.assertRaises(QualificationRequired):
                find_qualification(root, dict(key, containerTc=None))
            with self.assertRaises(RuntimeError):
                find_qualification(root, key, evidence)
