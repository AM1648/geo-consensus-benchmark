import subprocess
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from orchestrator.bench import InfrastructureFailure, audit_preflight, confirm_rtt, preflight, qdiscs, verify_network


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
        results = audit_preflight(compose, plan, target_ids)
        if confirm_after:
            self.assertEqual(calls, ["20"])
            confirm_rtt(compose, plan, results)
        return results[0], calls

    def test_routine_probes_accept_one_of_three_without_rtt_confirmation(self):
        members = [{"id": i, "region": str(i), "host": f"10.1.0.{i + 1}"} for i in range(2)]
        counts = []

        def node(member, *args, **kwargs):
            counts.append(args[args.index("-c") + 1])
            return ping_result(3, 1 if member["id"] == 0 else 0, 900)

        results = preflight(SimpleNamespace(node=node), SimpleNamespace(members=members))
        self.assertEqual(counts, ["3", "3"])
        self.assertTrue(next(row for row in results if row["source"] == 0)["pass"])
        self.assertFalse(next(row for row in results if row["source"] == 1)["pass"])
        self.assertTrue(all("rttConfirmation" not in row for row in results))

    def test_qdisc_inspection_batches_commands(self):
        members = [{"id": i} for i in range(4)]
        inspected = []

        def node(member, shell, flags, script):
            inspected.append(member["id"])
            self.assertEqual((shell, flags), ("sh", "-ec"))
            for command in ("qdisc show", "filter show", "class show", "netem-seed-supported"):
                self.assertIn(command, script)
            stdout = "\n--tc-section--\n".join(("[]", "[]", "class htb 1:10 root", "1"))
            return subprocess.CompletedProcess([], 0, stdout, "")

        evidence = qdiscs(SimpleNamespace(node=node), None, members, validate=False)
        self.assertCountEqual(inspected, range(4))
        self.assertEqual(evidence["0"]["classes"], ["class htb 1:10 root"])
        self.assertTrue(evidence["0"]["seedSupported"])

    def test_targeted_checks_require_connectivity_and_unchanged_rules(self):
        members = [{"id": i, "region": str(i)} for i in range(2)]
        plan = SimpleNamespace(debug=True, members=members)
        compose = SimpleNamespace(node=lambda *args: subprocess.CompletedProcess([], 0, "tc version", ""))
        failed = {"source": 1, "target": 0, "pass": False}
        before = {str(i): {"classes": [], "filters": [], "qdiscs": [], "seedSupported": False} for i in range(2)}
        changed = dict(before, **{"0": dict(before["0"], classes=["changed"])})

        for reply, rules, error in ((True, before, None), (False, before, "Targeted connectivity"),
                                    (True, changed, "Shaping changed")):
            with self.subTest(reply=reply, error=error):
                env, timings = {}, {}
                with patch("orchestrator.bench.qdiscs", side_effect=[before, rules]), \
                        patch("orchestrator.bench.validate_qdiscs") as validate, \
                        patch("orchestrator.bench.preflight", return_value=[failed]), \
                        patch("orchestrator.bench.measure_peer", return_value={"pass": reply}) as diagnose:
                    if error:
                        with self.assertRaisesRegex(InfrastructureFailure, error):
                            verify_network(compose, plan, None, env, timings)
                    else:
                        verify_network(compose, plan, None, env, timings)
                        validate.assert_called_with(plan, members, before)
                diagnose.assert_called_once_with(compose, members[1], members[0], None, 6, "0.1", min_replies=1)
                self.assertEqual(env["preflight"], [failed])
                self.assertEqual(env["preflightEscalation"], [{**failed, "pass": reply}])
                self.assertEqual(bool(env.get("preflightRecovered")), error is None)
                self.assertEqual(set(timings), {"networkConfigurationValidation", "networkConnectivityVerification",
                                                "networkConditionalDiagnostics"})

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
