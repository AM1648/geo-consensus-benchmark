import subprocess
from types import SimpleNamespace
import unittest

from orchestrator.bench import confirm_rtt, preflight


def ping_result(sent, received, rtt, duplicate=False):
    replies = [f"64 bytes from 10.1.0.2: icmp_seq={seq} ttl=64 time={rtt} ms"
               for seq in range(received, 0, -1)]
    if duplicate:
        replies.append(f"{replies[-1]} (DUP!)")
    duplicates = ", +1 duplicates" if duplicate else ""
    replies.append(f"{sent} packets transmitted, {received} received{duplicates}, 0% packet loss")
    return subprocess.CompletedProcess([], int(not received), "\n".join(replies), "")


class PreflightTests(unittest.TestCase):
    def run_probes(self, short, confirmation, target_ids=None, *, confirm_after=False):
        members = [{"id": i, "region": str(i), "host": f"10.1.0.{i + 1}"} for i in range(2)]
        plan = SimpleNamespace(members=members, matrix=SimpleNamespace(
            link=lambda source, target: SimpleNamespace(rtt=100)))
        calls = []

        def node(member, *args, **kwargs):
            if member["id"] == 1:
                return ping_result(20, 20, 100)
            calls.append(args[args.index("-c") + 1])
            return short if calls[-1] == "20" else confirmation

        compose = SimpleNamespace(node=node)
        results = preflight(compose, plan, target_ids)
        if confirm_after:
            self.assertEqual(calls, ["20"])
            confirm_rtt(compose, plan, results)
        return results[0], calls

    def test_confirms_only_an_rtt_miss_and_retains_both_samples(self):
        result, calls = self.run_probes(ping_result(20, 14, 106), ping_result(320, 224, 105))
        self.assertEqual(calls, ["20", "320"])
        self.assertEqual(result["observedMedianMs"], 106)
        self.assertEqual(result["rttConfirmation"]["observedMedianMs"], 105)
        self.assertTrue(result["pass"])

    def test_confirmation_retains_the_original_rtt_and_reply_requirements(self):
        for confirmation in (ping_result(320, 320, 106), ping_result(320, 223, 100)):
            with self.subTest(confirmation=confirmation.stdout.rsplit("\n", 1)[-1]):
                result, calls = self.run_probes(ping_result(20, 20, 106), confirmation)
                self.assertEqual(calls, ["20", "320"])
                self.assertFalse(result["pass"])

    def test_passing_rtt_and_failed_connectivity_end_with_the_short_probe(self):
        for short, passed in ((ping_result(20, 20, 100), True),
                              (ping_result(20, 13, 106, duplicate=True), False),
                              (ping_result(19, 19, 106), False)):
            with self.subTest(passed=passed):
                result, calls = self.run_probes(short, None)
                self.assertEqual(calls, ["20"])
                self.assertEqual(result["pass"], passed)
                self.assertNotIn("rttConfirmation", result)

    def test_post_heal_check_keeps_the_short_probe(self):
        result, calls = self.run_probes(ping_result(20, 20, 106), None, target_ids={0})
        self.assertEqual(calls, ["20"])
        self.assertFalse(result["pass"])


    def test_post_heal_confirmation_uses_the_retained_short_sample(self):
        result, calls = self.run_probes(ping_result(20, 20, 106), ping_result(320, 320, 100),
                                       target_ids={0}, confirm_after=True)
        self.assertEqual(calls, ["20", "320"])
        self.assertEqual(result["observedMedianMs"], 106)
        self.assertTrue(result["pass"])
