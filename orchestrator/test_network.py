import json
from pathlib import Path
import tempfile
import unittest

from orchestrator.bench import OPEN_LOOP_RAMP, PROTOCOLS, Compose, Plan, render, transfer_events, wait_leader
from orchestrator.network import Link, Matrix, drop_filter


class NetworkTests(unittest.TestCase):
    def test_wpaxos_balanced_setup_and_smoke_key_count_share_node_and_client_config(self):
        config = Path("configurations/experiments/raft-smoke.json")
        overrides = {"protocol": "wpaxos", "smokeKeys": 24,
                     "nodeLimits": {"intake": 64, "calls": 96, "messageBytes": 65536}}
        plan = Plan(config, overrides)
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            render(plan, directory)
            node = json.loads((directory / "node-0/node.json").read_text())
            client = json.loads((directory / "client-0/client.json").read_text())
            self.assertEqual(node["wpaxos"]["keys"], client["workload"]["keys"])
            self.assertEqual(node["wpaxos"]["seed"], client["workload"]["seed"])
            self.assertIsNone(plan.effective(plan.image)["requestedInitialLeader"])
            self.assertNotIn("initialElection", node["timingMs"])
            self.assertEqual(set(node["wpaxos"]["nearby"]), set(plan.regions))
        with self.assertRaises(ValueError):
            Plan(Path("configurations/experiments/raft-t1-pilot.json"),
                 dict(overrides, requireInitialLeader=False))

    def test_configured_production_workload_is_shared_by_all_entries(self):
        for protocol in PROTOCOLS:
            config = Path("configurations/experiments/raft-t1-pilot.json")
            workload = dict(json.loads(config.read_text())["workload"], keys=10_000, zipfExponent=.70,
                            locality="LOCAL_80")
            plan = Plan(config, {"protocol": protocol, "requireInitialLeader": False, "workload": workload})
            with self.subTest(protocol=protocol), tempfile.TemporaryDirectory() as tmp:
                directory = Path(tmp)
                render(plan, directory)
                node = json.loads((directory / "node-0/node.json").read_text())
                client = json.loads((directory / "client-0/client.json").read_text())
                self.assertEqual(node["keys"], 10_000)
                expected = dict(workload, rampUpSeconds=OPEN_LOOP_RAMP)
                self.assertEqual(client["workload"], expected)
                self.assertEqual(plan.effective(plan.image)["config"]["workload"], expected)
                if protocol == "wpaxos":
                    self.assertEqual(node["wpaxos"]["keys"], node["keys"])

    def test_zipf_exponent_validation_allows_positive_finite_values(self):
        path = Path("configurations/experiments/readiness-t1.json")
        workload = json.loads(path.read_text())["workload"]
        self.assertEqual(Plan(path, {"workload": dict(workload, zipfExponent=1.2)}).zipf_exponent, 1.2)
        for exponent in (0, -1, float("inf"), float("nan")):
            with self.assertRaisesRegex(ValueError, "finite and positive"):
                Plan(path, {"workload": dict(workload, zipfExponent=exponent)})

    def test_paxos_entries_render_distinct_quorum_policies(self):
        config = Path("configurations/experiments/raft-t1-pilot.json")
        for protocol, expected in (("multipaxos", {"phaseOne": 13, "phaseTwo": 13}),
                                   ("flexible-multipaxos", {"phaseOne": 18, "phaseTwo": 8})):
            with self.subTest(protocol=protocol), tempfile.TemporaryDirectory() as tmp:
                plan = Plan(config, {"protocol": protocol})
                directory = Path(tmp)
                render(plan, directory)
                self.assertEqual(plan.effective(plan.image)["protocol"], protocol)
                self.assertEqual(plan.effective(plan.image)["quorums"], expected)
                config_json = json.loads((directory / "node-0/node.json").read_text())
                self.assertEqual(config_json["protocol"], protocol)
                self.assertNotIn("simulationQuorums", config_json)

    def test_paxos_leader_evidence_preserves_full_ballot_and_sparse_decisions(self):
        from unittest.mock import patch
        import time

        compose = Compose(Path("."), "test")
        def logs(owner):
            return "\n".join(f'node-{node} | INFO paxos_progress mono="{time.monotonic_ns()}" '
                             f'node="{node}" term="2" ballotOwner="{ballot_owner}" leader="0" '
                             f'commit="0" applied="0" decidedTail="2,4"'
                             for node, ballot_owner in ((0, 0), (1, owner)))

        with patch.object(compose, "logs", return_value=logs(0)):
            ready = wait_leader(compose, [{}, {}], seconds=.01, paxos=True)
            self.assertEqual(ready["decidedTail"], [2, 4])
        with patch.object(compose, "logs", return_value=logs(1)), patch("orchestrator.bench.time.sleep"):
            with self.assertRaises(RuntimeError):
                wait_leader(compose, [{}, {}], seconds=.001, paxos=True)

    def test_geographic_scores_weight_other_regions_by_replica_count(self):
        manifest = {"intraRegion": {"rttMs": 1, "rttStddevMs": 0, "roundTripLoss": 0},
                    "links": [{"regions": [left, right], "rttMs": rtt, "rttStddevMs": 0, "roundTripLoss": 0}
                              for left, right, rtt in (("a", "b", 20), ("a", "c", 100), ("b", "c", 60))]}
        members = [{"id": i, "region": region} for i, region in enumerate("aaabbc")]
        matrix = Matrix(manifest, "abc")
        self.assertEqual(matrix.geographic_scores(members),
                         {0: 70 / 3, 1: 70 / 3, 2: 70 / 3, 3: 15, 4: 15, 5: 42})
        self.assertEqual(matrix.geographic_scores(members[:3]), dict.fromkeys(range(3), 0.0))

    def test_geolm_is_a_distinct_entry_with_shared_topology_and_start_barrier(self):
        config = Path("configurations/experiments/raft-smoke.json")
        baseline = Plan(config)
        geographic = Plan(config, {"protocol": "raft-geolm"})
        self.assertEqual(baseline.members, geographic.members)
        self.assertEqual(baseline.timers, geographic.timers)
        self.assertFalse(baseline.geo_scores)
        self.assertEqual(geographic.effective(geographic.image)["protocol"], "raft-geolm")
        self.assertEqual(min(geographic.geo_scores, key=geographic.geo_scores.get), 1)
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            render(geographic, directory)
            compose = json.loads((directory / "compose.json").read_text())
            expected = {str(node): score for node, score in geographic.geo_scores.items()}
            for member in geographic.members:
                service = f"node-{member['id']}"
                self.assertEqual(json.loads((directory / service / "node.json").read_text())["geoScoresMs"], expected)
                self.assertEqual(compose["services"][service]["environment"]["BENCH_START_FILE"],
                                 "/sync/start-epoch-ms")

    def test_transfer_events_keep_scores_and_sort_by_monotonic_time(self):
        log = ('node-2 | INFO raft_transfer event="triggered" mono="25" node="2" target="1" '
               'term="3" lastIndex="8" elapsedNs="5" leaderScoreMs="135.04" targetScoreMs="94.38"\n'
               'node-2 | INFO raft_transfer event="started" mono="20" node="2" target="1" '
               'term="3" lastIndex="8" elapsedNs="0" leaderScoreMs="135.04" targetScoreMs="94.38"\n')
        started, triggered = transfer_events(log)
        self.assertEqual((started["event"], triggered["event"]), ("started", "triggered"))
        self.assertEqual((triggered["target"], triggered["elapsedNs"], triggered["targetScoreMs"]), (1, 5, 94.38))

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
