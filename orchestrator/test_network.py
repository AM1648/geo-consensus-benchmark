import json
from pathlib import Path
import tempfile
import unittest

from orchestrator.bench import Plan, render
from orchestrator.network import Link, Matrix, drop_filter


class NetworkTests(unittest.TestCase):
    def test_geographic_scores_weight_other_regions_by_replica_count(self):
        manifest = {"intraRegion": {"rttMs": 1, "rttStddevMs": 0, "roundTripLoss": 0},
                    "links": [{"regions": [left, right], "rttMs": rtt, "rttStddevMs": 0, "roundTripLoss": 0}
                              for left, right, rtt in (("a", "b", 20), ("a", "c", 100), ("b", "c", 60))]}
        members = [{"id": i, "region": region} for i, region in enumerate("aaabbc")]
        matrix = Matrix(manifest, "abc")
        self.assertEqual(matrix.geographic_scores(members),
                         {0: 70 / 3, 1: 70 / 3, 2: 70 / 3, 3: 15, 4: 15, 5: 42})
        self.assertEqual(matrix.geographic_scores(members[:3]), dict.fromkeys(range(3), 0.0))

    def test_symmetric_model(self):
        link = Link(20, 2 ** .5, .19)
        self.assertEqual(link.delay_us, 10_000)
        self.assertEqual(link.jitter_us, 1000)
        self.assertAlmostEqual(link.loss_percent, 10)

    def test_compose_uses_persistent_nodes_and_unshaped_client_addresses(self):
        config = Path("configurations/experiments/raft-smoke.json")
        plan = Plan(config)
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            render(plan, directory)
            compose = json.loads((directory / "compose.json").read_text())
            self.assertEqual(plan.effective(plan.image)["shapingProfile"], "netem-delay-jitter-loss-v2")
            services = compose["services"]
            self.assertEqual(len(services), 6)
            for service, cfg in services.items():
                self.assertEqual(cfg["image"], plan.image)
                if service.startswith("node"):
                    self.assertIn("NET_ADMIN", cfg["cap_add"])
                    self.assertTrue(any(volume.endswith(":/data") for volume in cfg["volumes"]))
                    script = (directory / service / "shape.sh").read_text()
                    netem_commands = [line for line in script.splitlines() if " netem limit " in line]
                    self.assertEqual(len(netem_commands), 2)
                    for line in netem_commands:
                        self.assertIn(f"netem limit {plan.config['queuePackets']} delay ", line)
                        self.assertIn("distribution normal loss random", line)
                        self.assertTrue({"rate", "reorder", "gap"}.isdisjoint(line.split()))
                    ceiling = plan.config["ceilingMbit"]
                    self.assertEqual(script.count(f"htb rate {ceiling}mbit ceil {ceiling}mbit burst 1mb cburst 1mb"), 2)
                    self.assertNotIn("pfifo", script)
                    self.assertTrue(all(addr not in script for addr in plan.client_ips.values()))
                else:
                    self.assertNotIn("cap_add", cfg)
                    self.assertEqual(cfg["environment"]["BENCH_START_FILE"], "/sync/start-epoch-ms")

    def test_partition_filter_precedes_impairment_filters(self):
        rule = drop_filter("10.76.0.4")
        self.assertEqual(rule[rule.index("prio") + 1], "1")
        self.assertIn("10.76.0.4/32", rule)
        self.assertEqual(rule[-1], "drop")

    def test_representative_probes_cover_every_replica_and_regional_direction(self):
        from orchestrator.network import representative_pairs
        members = [{"id": i, "region": region} for i, region in enumerate("aaabbbc")]
        pairs = list(representative_pairs(members, cover_replicas=True))
        self.assertEqual(pairs, list(representative_pairs(members[::-1], cover_replicas=True)))
        self.assertEqual({(a["region"], b["region"]) for a, b in pairs},
                         {(a, b) for a in "abc" for b in "abc" if a != b} | {("a", "a"), ("b", "b")})
        self.assertEqual({a["id"] for a, _ in pairs}, set(range(7)))
        self.assertEqual({b["id"] for _, b in pairs}, set(range(7)))
