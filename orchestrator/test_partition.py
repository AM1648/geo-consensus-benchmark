from subprocess import CompletedProcess
from types import SimpleNamespace
import unittest

from orchestrator.bench import partition_batches


class PartitionTests(unittest.TestCase):
    def test_each_replica_receives_one_batch_and_heal_only_removes_fault_filters(self):
        members = [{"id": i, "host": f"10.0.0.{i+2}"} for i in range(3)]
        calls = {}

        def node(member, *args, input, check):
            self.assertEqual(args, ("tc", "-batch", "-"))
            calls[member["id"]] = input.splitlines()
            return CompletedProcess(args, 0, "", "")

        compose = SimpleNamespace(node=node)
        apply = partition_batches(compose, members, {0, 1}, heal=False)
        self.assertEqual([len(calls[i]) for i in range(3)], [1, 1, 2])
        self.assertTrue(all("10.0.0.4/32" in calls[i][0] for i in (0, 1)))
        self.assertEqual({line.split()[-3] for line in calls[2]}, {"10.0.0.2/32", "10.0.0.3/32"})
        self.assertTrue(all(row["startMonoNs"] <= row["endMonoNs"] and row["error"] is None for row in apply))
        partition_batches(compose, members, {0, 1}, heal=True)
        self.assertTrue(all(lines == ["filter del dev eth0 parent 1: protocol ip prio 1"]
                            for lines in calls.values()))
