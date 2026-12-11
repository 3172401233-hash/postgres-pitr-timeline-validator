import time
import unittest

from postgres_pitr_timeline_validator.limits import Limits
from postgres_pitr_timeline_validator.performance import benchmark_archive_slo, modeled_recovery_seconds
from postgres_pitr_timeline_validator.scenario import advance_replicas, create_incident_lab, run_canonical_incident, stage_incident


class SLOTests(unittest.TestCase):
    def test_archive_slo_model_meets_thresholds_and_is_deterministic(self):
        first = benchmark_archive_slo(iterations=5_000, limits=Limits())
        second = benchmark_archive_slo(iterations=5_000, limits=Limits())
        self.assertTrue(first.ok)
        self.assertGreaterEqual(first.throughput_ratio, 0.80)
        self.assertLessEqual(first.p99_ratio, 1.15)
        self.assertEqual(first.to_dict(), second.to_dict())

    def test_canonical_recovery_is_well_below_ten_seconds(self):
        report = run_canonical_incident()
        self.assertLess(report.elapsed_seconds, 10.0)
        self.assertLess(modeled_recovery_seconds(10, 3), 10.0)

    def test_real_in_process_canonical_run_is_fast(self):
        started = time.perf_counter()
        report = run_canonical_incident()
        elapsed = time.perf_counter() - started
        self.assertTrue(report.ok)
        self.assertLess(elapsed, 10.0)


class ReplicationTests(unittest.TestCase):
    def test_unaffected_replicas_keep_catching_up_on_new_timeline(self):
        lab = create_incident_lab()
        stage_incident(lab)
        report = lab.coordinator.recover(lab.request)
        self.assertTrue(report.ok)
        initial = {replica.replica_id: (replica.applied_lsn, replica.applied_segments) for replica in lab.replicas}
        advance_replicas(lab)
        for replica in lab.replicas:
            self.assertTrue(replica.active)
            self.assertEqual(replica.errors, 0)
            self.assertEqual(replica.timeline_id, 2)
            self.assertGreater(replica.applied_segments, initial[replica.replica_id][1])
            self.assertGreaterEqual(replica.applied_lsn, 268439296)
        serialized = report.to_dict()
        self.assertTrue(all(replica["errors"] == 0 for replica in serialized["replicas"]))

    def test_healthy_replica_checks_are_present_in_report(self):
        report = run_canonical_incident()
        replica_check = next(check for check in report.checks if check.name == "unaffected-replicas-continue-catching-up")
        self.assertTrue(replica_check.ok, replica_check.detail)


if __name__ == "__main__":
    unittest.main()
