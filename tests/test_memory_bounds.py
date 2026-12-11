import unittest

from postgres_pitr_timeline_validator.acceptance import run_memory_cap_matrix
from postgres_pitr_timeline_validator.limits import BoundedMetadataTable, BoundedQueue, Limits, MemoryAccountant
from postgres_pitr_timeline_validator.errors import CapacityExceeded
from postgres_pitr_timeline_validator.scenario import create_incident_lab, run_canonical_incident, stage_incident
from postgres_pitr_timeline_validator.validator import memory_limit_check


class CapacityPrimitiveTests(unittest.TestCase):
    def test_accountant_enforces_byte_limit(self):
        accountant = MemoryAccountant(120, "test")
        accountant.charge("x" * 40)
        with self.assertRaises(CapacityExceeded):
            accountant.charge("y" * 80)
        accountant.release(40 + 64)
        accountant.charge("z" * 20)
        self.assertLessEqual(accountant.used_bytes, 100)

    def test_bounded_queue_rejects_overflow_and_allows_pop(self):
        queue = BoundedQueue("test-queue", max_entries=2, max_bytes=10_000)
        queue.push({"id": 1})
        queue.push({"id": 2})
        with self.assertRaises(CapacityExceeded):
            queue.push({"id": 3})
        self.assertEqual(queue.pop_left(), {"id": 1})
        queue.push({"id": 3})
        self.assertEqual(len(queue), 2)
        self.assertLessEqual(queue.accountant.used_bytes, queue.accountant.limit_bytes)

    def test_bounded_metadata_table_enforces_entries_and_bytes(self):
        table = BoundedMetadataTable("test-table", max_entries=2, max_bytes=10_000)
        table.add("a", {"value": 1})
        table.add("b", {"value": 2})
        with self.assertRaises(CapacityExceeded):
            table.add("c", {"value": 3})

        byte_table = BoundedMetadataTable("byte-table", max_entries=100, max_bytes=32)
        with self.assertRaises(CapacityExceeded):
            byte_table.add("large", {"payload": "x" * 100})


class NamedMetadataCapTests(unittest.TestCase):
    def test_memory_cap_matrix_passes(self):
        checks = run_memory_cap_matrix()
        self.assertGreaterEqual(len(checks), 5)
        for check in checks:
            self.assertTrue(check.ok, check.detail)

    def test_canonical_memory_stats_respect_all_caps(self):
        report = run_canonical_incident()
        check = memory_limit_check(report.memory_stats)
        self.assertTrue(check.ok, check.detail)
        stats = report.memory_stats
        self.assertLessEqual(stats["timeline_history"]["entries"], stats["timeline_history"]["max_entries"])
        self.assertLessEqual(stats["pending_archive_segments"]["entries"], stats["pending_archive_segments"]["max_entries"])
        self.assertLessEqual(stats["recovery_queue"]["entries"], stats["recovery_queue"]["max_entries"])
        self.assertLessEqual(stats["checkpoint_metadata"]["entries"], stats["checkpoint_metadata"]["max_entries"])
        self.assertEqual(stats["pending_archive_segments"]["entries"], 0)
        self.assertEqual(stats["recovery_queue"]["entries"], 0)
        self.assertGreaterEqual(stats["checkpoint_metadata"]["entries"], 2)

    def test_staged_pending_queue_is_under_default_cap(self):
        lab = create_incident_lab()
        stage_incident(lab)
        stats = lab.coordinator.pending.stats()
        self.assertLessEqual(stats["entries"], Limits().max_pending_segments)
        self.assertLessEqual(stats["used_bytes"], stats["limit_bytes"])


if __name__ == "__main__":
    unittest.main()
