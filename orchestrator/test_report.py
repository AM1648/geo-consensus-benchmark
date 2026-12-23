import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from orchestrator.report import SECOND, recovery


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
