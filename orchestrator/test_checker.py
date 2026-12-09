import time
import unittest

from orchestrator.checker import Operation, check_records, search_register


def put(seq, start, end, value):
    return Operation("client", seq, "key-0", start, end, True, value)


def get(seq, start, end, value):
    return Operation("client", seq, "key-0", start, end, False, value)


def check(*ops):
    return search_register("genesis:0", ops, deadline_ns=time.monotonic_ns() + 1_000_000_000,
                           max_states=100, max_operations=100)


class CheckerTests(unittest.TestCase):
    def test_overlap_can_linearize_against_completion_order(self):
        self.assertTrue(check(put(1, 0, 10, "write:1"), get(2, 1, 5, "write:1"),
                              put(3, 6, 8, "write:3")))

    def test_read_cannot_observe_a_future_write(self):
        self.assertFalse(check(get(1, 0, 2, "write:2"), put(2, 3, 4, "write:2")))

    def test_nonoverlapping_read_cannot_see_overwritten_value(self):
        self.assertFalse(check(put(1, 0, 1, "write:1"), put(2, 2, 3, "write:2"),
                               get(3, 4, 5, "write:1")))

    def test_pending_write_can_take_effect_after_client_timeout(self):
        self.assertTrue(check(put(1, 0, None, "write:1"), put(2, 10, 11, "write:2"),
                              get(3, 12, 13, "write:2"), get(4, 14, 15, "write:1")))

    def test_pending_write_cannot_take_effect_twice(self):
        self.assertFalse(check(put(1, 0, None, "write:1"), get(2, 1, 2, "write:1"),
                               put(3, 3, 4, "write:3"), get(4, 5, 6, "write:1")))

    def test_bound_reports_unknown(self):
        row = dict(client="c", sequence=0, key="key-0", operation="GET", outcome="SUCCESS",
                   inputValueId=None, outputValueId="genesis:0", invocationNs=1, responseNs=2)
        self.assertEqual(check_records([row], max_operations=0)["status"], "UNKNOWN")


if __name__ == "__main__":
    unittest.main()
