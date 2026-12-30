import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from orchestrator.report import SECOND, recovery, summarize


class RecoveryTests(unittest.TestCase):
    def measure(self, outage=(), end=120, heal=60):
        with TemporaryDirectory() as tmp:
            directory = Path(tmp)
            (directory / "env.json").write_text(json.dumps({"startMonoNs": 0}))
            (directory / "fault.json").write_text(json.dumps(
                {"injectMonoNs": 40 * SECOND, "healMonoNs": int(heal * SECOND)}))
            values = [(s * SECOND, 1000) for s in range(end) if s not in outage]
            return recovery({"inject": 40, "measureEnd": end},
                            {("all", "all"): values}, directory)["regions"]["all"]

    def test_outage_after_initial_recovery_is_measured_from_heal(self):
        result = self.measure(range(63, 79))
        self.assertEqual(result["sinceInjectionNs"], 10 * SECOND)
        self.assertEqual(result["postHeal"]["onsetSeconds"], 88)
        self.assertEqual(result["postHeal"]["confirmedSeconds"], 98)
        self.assertEqual(result["sinceHealNs"], 38 * SECOND)

    def test_reports_first_confirmed_recovery_after_a_post_heal_outage(self):
        result = self.measure((*range(63, 79), *range(105, 120)))
        self.assertEqual(result["postHeal"]["confirmedSeconds"], 98)

    def test_post_heal_confirmation_can_be_censored_independently(self):
        result = self.measure(range(105, 120))
        self.assertEqual(result["status"], "CONFIRMED")
        self.assertEqual(result["postHeal"], {"status": "CENSORED", "throughSeconds": 120})
        self.assertIsNone(result["sinceHealNs"])

    def test_already_recovered_with_sustained_health_is_zero(self):
        self.assertEqual(self.measure(heal=60.5)["sinceHealNs"], 0)

    def test_empty_reference_is_undefined(self):
        self.assertEqual(self.measure(range(20, 40)), {"status": "UNDEFINED_BASELINE"})

    def test_new_reference_uses_both_halves_and_excludes_cooldown(self):
        from orchestrator.bench import FAULT_TIMELINE

        with TemporaryDirectory() as tmp:
            directory = Path(tmp)
            (directory / "env.json").write_text(json.dumps({"startMonoNs": 0}))
            (directory / "fault.json").write_text(json.dumps(
                {"injectMonoNs": 120 * SECOND, "healMonoNs": 140 * SECOND}))
            # First reference half has 2 responses/s, second has 4. After the fault,
            # 3/s meets the full-reference threshold but would fail a 15-second reference.
            counts = {s: 2 if s < 105 else 4 for s in range(90, 120)}
            counts[89] = 100  # Warm-up must not raise the reference threshold.
            counts.update({s: 3 for s in range(241, 270)})
            values = [(s * SECOND, 1000) for s, count in counts.items() for _ in range(count)]
            result = recovery(FAULT_TIMELINE, {("all", "all"): values}, directory)["regions"]["all"]
            self.assertEqual(result["postHeal"]["confirmedSeconds"], 260)
            delayed = [(t, ns) for t, ns in values if t != 241 * SECOND]
            result = recovery(FAULT_TIMELINE, {("all", "all"): delayed}, directory)["regions"]["all"]
            self.assertEqual(result["postHeal"], {"status": "CENSORED", "throughSeconds": 260})
            self.assertIsNone(result["sinceHealNs"])

    def test_affected_key_service_and_replica_catch_up_use_separate_observations(self):
        with TemporaryDirectory() as tmp:
            directory = Path(tmp)
            (directory / "env.json").write_text(json.dumps({"startMonoNs": 0}))
            (directory / "fault.json").write_text(json.dumps(
                {"injectMonoNs": 40 * SECOND, "healMonoNs": 60 * SECOND,
                 "catchUp": {"1": 80 * SECOND, "2": None}}))
            global_values = [(s * SECOND, 1000) for s in range(120)]
            affected = [(s * SECOND, 1000) for s in range(120) if not 40 <= s < 68]
            result = recovery({"inject": 40, "measureEnd": 120},
                              {("all", "all"): global_values,
                               ("affectedWpaxosKeys", "all"): affected}, directory)
            self.assertEqual(result["regions"]["all"]["beforeHeal"]["status"], "CONFIRMED")
            self.assertEqual(result["affectedWpaxosKeys"]["beforeHeal"]["status"], "CENSORED")
            self.assertEqual(result["affectedWpaxosKeys"]["postHeal"]["status"], "CONFIRMED")
            self.assertEqual(result["catchUpFromRestartNs"], {"1": 20 * SECOND, "2": None})


class TrafficCoverageTests(unittest.TestCase):
    def test_reports_crash_gap_and_counts_restarted_incarnation_from_zero(self):
        from orchestrator.report import traffic
        with TemporaryDirectory() as tmp:
            directory = Path(tmp)
            (directory / "config.json").write_text(json.dumps({"members": [{"id": 0}, {"id": 1}]}))
            (directory / "env.json").write_text(json.dumps({"startMonoNs": 1000}))
            rows = [
                {"node": 0, "incarnation": 900, "mono": 1002, "wanBytes": 100},
                {"node": 0, "incarnation": 900, "mono": 1040, "wanBytes": 140},
                {"node": 0, "incarnation": 1070, "counterStartMono": 1070, "mono": 1075, "wanBytes": 20},
                {"node": 0, "incarnation": 1070, "counterStartMono": 1070, "mono": 1100, "wanBytes": 55},
            ]
            (directory / "node-progress.json").write_text(json.dumps(rows))
            report = traffic(directory, 0, 100, 1)
            self.assertEqual(report["sampledNodeCounters"]["wanBytes"], 95)
            self.assertEqual([row["counters"]["wanBytes"] for row in report["sampleCoverage"]], [40, 55])
            self.assertEqual(report["uncovered"], [{"node": 0, "startNs": 0, "endNs": 2},
                                                  {"node": 0, "startNs": 40, "endNs": 70},
                                                  {"node": 1, "startNs": 0, "endNs": 100}])
            self.assertFalse(report["nodeCountersExact"])


class WorkloadReportTests(unittest.TestCase):
    def test_ramp_and_warmup_arrivals_are_excluded_from_the_measurement_cohort(self):
        with TemporaryDirectory() as tmp:
            directory = Path(tmp)
            client = directory / "client-0/results/region-east-client-0"
            client.mkdir(parents=True)
            (client / "config.yaml").write_text('{"region": "east"}')
            (client / "traffic.csv").write_text("observed_ns,kind,framed_bytes\n")
            rows = ((19, 20), (89, 94), (90, 91), (149, 151), (150, 151))
            (client / "operations.csv").write_text(
                "scheduled_ns,terminal_ns,outcome,attempts,operation,scheduler_lag_ns,first_send_ns,status,latency_ns\n"
                + "".join(f"{start*SECOND},{end*SECOND},SUCCESS,1,GET,0,{start*SECOND},OK,{(end-start)*SECOND}\n"
                          for start, end in rows))
            for name, value in {
                "config": {"timelineSeconds": {"warmup": 90, "measureEnd": 150},
                           "config": {"workload": {"globalRate": 27, "rampUpSeconds": 40}}},
                "env": {"startMonoNs": 0}, "node-progress": [],
            }.items():
                (directory / f"{name}.json").write_text(json.dumps(value))
            summary, series = summarize(directory)
            cohort = next(row for row in summary["cohorts"] if row["region"] == row["operation"] == "all")
            self.assertEqual((cohort["offered"], cohort["successes"], cohort["arrivalGoodputPerSecond"]), (2, 2, 2 / 60))
            self.assertEqual(cohort["latency"]["p95Ns"], 2 * SECOND)
            self.assertEqual(cohort["pendingIssuedAtMeasurementEnd"], 1)
            self.assertEqual(summary["workload"]["rampUpSeconds"], 40)
            warmup = [r for r in series if r["region"] == r["operation"] == "all" and r["second"] < 90]
            self.assertEqual(sum(r["successesFromCohort"] for r in warmup), 2)
            effective = {"timelineSeconds": {"warmup": 60, "measureEnd": 120},
                         "config": {"workload": {"globalRate": 27}, "closedLoopConcurrency": 8,
                                    "closedLoopRampSeconds": 20}}
            (directory / "config.json").write_text(json.dumps(effective))
            closed, _ = summarize(directory)
            self.assertEqual(closed["workload"]["closedLoopRampSeconds"], 20)
            totals = next(row for row in closed["cohorts"] if row["region"] == row["operation"] == "all")
            self.assertIsNone(totals["nominalOfferedPerSecond"])
            self.assertEqual(totals["offered"], 2)

    def test_preserves_unsuccessful_workload_and_separate_leadership_phases(self):
        with TemporaryDirectory() as tmp:
            directory = Path(tmp)
            client = directory / "client-0/results/region-east-client-0"
            client.mkdir(parents=True)
            (client / "config.yaml").write_text('{"region": "east"}')
            (client / "traffic.csv").write_text("observed_ns,kind,framed_bytes\n")
            (client / "operations.csv").write_text(
                "scheduled_ns,terminal_ns,outcome,attempts,operation,scheduler_lag_ns,first_send_ns,status\n"
                "1000000000,2500000000,INDETERMINATE,2,GET,0,1100000000,DEADLINE_EXCEEDED\n")
            artifacts = {
                "config": {"timelineSeconds": {"warmup": 1, "measureEnd": 2}, "requestedInitialLeader": 0},
                "env": {"startMonoNs": 0, "leaderBeforeWorkload": {"node": 0}},
                "node-progress": [{"node": 0, "term": 1, "leader": 0, "mono": 1},
                                  {"node": 0, "term": 2, "leader": -1, "mono": SECOND}],
            }
            for name, value in artifacts.items():
                (directory / f"{name}.json").write_text(json.dumps(value))
            summary, _ = summarize(directory)
            cohort = next(row for row in summary["cohorts"] if row["region"] == row["operation"] == "all")
            self.assertEqual((cohort["offered"], cohort["successes"], cohort["retryAttempts"]), (1, 0, 1))
            self.assertEqual(cohort["outcomes"], {"INDETERMINATE": 1})
            self.assertEqual((cohort["scheduledArrivals"], cohort["issuedRequests"],
                              cohort["pendingIssuedAtMeasurementEnd"], cohort["protocolTimeouts"],
                              cohort["unresolved"]), (1, 1, 1, 1, 1))
            self.assertIsNone(cohort["latency"]["p95Ns"])
            self.assertEqual(summary["leadership"]["warmup"]["selfReportedLeaders"], [0])
            self.assertEqual(summary["leadership"]["measurement"]["observations"][0]["leader"], -1)


class ResourceSummaryTests(unittest.TestCase):
    def test_replica_metrics_preserve_incarnations_and_host_pressure(self):
        from orchestrator.report import resource_summary
        with TemporaryDirectory() as tmp:
            directory = Path(tmp)
            samples = {"start": {"monoNs": 0, "cpuTicks": [10, 0, 0, 50, 0, 0, 0, 0],
                                 "pressureTotalMicros": {"cpu.some": 5}},
                       "end": {"monoNs": 30, "cpuTicks": [30, 0, 0, 70, 0, 0, 0, 0],
                               "pressureTotalMicros": {"cpu.some": 15}}}
            (directory / "env.json").write_text(json.dumps({"startMonoNs": 0, "workloadHostSamples": samples}))
            rows = [{"node": 0, "incarnation": inc, "mono": mono, "cpuUsageMicros": cpu,
                     "cgroupMemoryPeakBytes": memory}
                    for inc, mono, cpu, memory in [(1, 10, 90, 700), (1, 20, 120, 800), (2, 29, 1, 500)]]
            (directory / "node-progress.json").write_text(json.dumps(rows))
            result = resource_summary(directory, 10, 30)
            self.assertEqual(result["host"]["cpuNonIdleFraction"], .5)
            self.assertEqual(result["host"]["pressureMicros"], {"cpu.some": 10})
            first, restarted = result["replicaIncarnations"]
            self.assertEqual((first["cpuMicros"], first["memoryPeakBytesThroughSample"]), (30, 800))
            self.assertIsNone(restarted["cpuMicros"])
