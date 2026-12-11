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
