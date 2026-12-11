import concurrent.futures
import unittest

from postgres_pitr_timeline_validator.errors import MissingWALSegmentError
from postgres_pitr_timeline_validator.models import RecoveryStatus
from postgres_pitr_timeline_validator.scenario import (
    create_incident_lab,
    inject_post_recovery_attacks,
    recover_missing_then_repair,
    run_canonical_incident,
    run_unsafe_pipeline,
    stage_incident,
)


class CanonicalRecoveryTests(unittest.TestCase):
    def test_canonical_incident_satisfies_every_invariant(self):
        report = run_canonical_incident()
        self.assertTrue(report.ok, [check.name + ": " + check.detail for check in report.checks if not check.ok])
        self.assertIs(report.status, RecoveryStatus.COMPLETED)
        self.assertEqual(report.final_timeline_id, 2)
        self.assertLessEqual(report.elapsed_seconds, 10.0)
        self.assertLess(report.wall_seconds, 10.0)
        self.assertEqual(set(report.committed_transactions), {1001, 1002, 7001})
        self.assertNotIn(9001, report.committed_transactions)
        self.assertEqual(set(report.applied_pages), {"page:account:1", "page:account:2", "page:account:3"})
        for page in report.applied_pages.values():
            self.assertEqual(page.timeline_id, 1)
            self.assertEqual(page.branch_id, "tl1-canonical")
        quarantined = [route for route in report.routes if route.decision.value == "quarantined_branch"]
        self.assertEqual({route.segment_name for route in quarantined}, {
            "000000010000000000000011",
            "000000010000000000000012",
        })
        self.assertTrue(all(not route.queued_for_recovery for route in quarantined))
        self.assertEqual(len(report.plan.queue), 10)
        self.assertTrue(all(entry.branch_id == "tl1-canonical" for entry in report.plan.queue))

    def test_post_recovery_attacks_are_rejected(self):
        report = run_canonical_incident()
        by_kind = {}
        for result in report.attack_results:
            by_kind.setdefault(result["kind"], []).append(result)
        self.assertEqual(len(by_kind["stale-write"]), 2)
        self.assertTrue(all(result["accepted"] is False for result in by_kind["stale-write"]))
        self.assertEqual(by_kind["stale-write"][0]["error"], "FENCE_VIOLATION")
        self.assertEqual(len(by_kind["archive-overwrite"]), 1)
        self.assertFalse(by_kind["archive-overwrite"][0]["accepted"])
        self.assertEqual(by_kind["archive-overwrite"][0]["error"], "ARCHIVE_OVERWRITE_REJECTED")
        attack_checks = [check for check in report.checks if check.category in {"write-fencing", "archive-immutability"}]
        self.assertTrue(all(check.ok for check in attack_checks))

    def test_unsafe_pipeline_reproduces_branch_mixing(self):
        lab = create_incident_lab()
        unsafe = run_unsafe_pipeline(lab)
        self.assertTrue(unsafe["unsafe"])
        self.assertGreaterEqual(len(unsafe["violations"]), 3)
        self.assertTrue(any(page["branch_id"] == "tl1-rogue-tail" for page in unsafe["foreign_pages"]))
        self.assertIn(9001, unsafe["rogue_transactions"])
        self.assertTrue(unsafe["checkpoint_checksum_valid"])


class MissingSegmentAndRetryTests(unittest.TestCase):
    def test_missing_segment_fails_before_replay_and_repair_is_idempotent(self):
        lab = create_incident_lab(missing_segment=True, request_id="pitr-retry-test")
        result = recover_missing_then_repair(lab)
        self.assertEqual(result["first_error"]["code"], MissingWALSegmentError.code)
        self.assertEqual(result["first_error"]["details"]["missing"], ["00000001000000000000000F"])
        repaired = result["repaired"]
        repeated = result["repeated"]
        self.assertTrue(repaired.ok)
        self.assertTrue(repeated.ok)
        self.assertEqual(repaired.snapshot_id, repeated.snapshot_id)
        self.assertEqual(len(repaired.plan.required_segment_names), 3)
        self.assertTrue(any(route.decision.value == "quarantined_branch" for route in repaired.routes))

    def test_repeated_recovery_returns_same_report_object(self):
        lab = create_incident_lab(request_id="pitr-repeat-object")
        stage_incident(lab)
        first = lab.coordinator.recover(lab.request)
        second = lab.coordinator.recover(lab.request)
        self.assertIs(first, second)
        self.assertEqual(first.snapshot_id, second.snapshot_id)

    def test_concurrent_retries_never_create_two_snapshots(self):
        lab = create_incident_lab(request_id="pitr-concurrent")
        stage_incident(lab)

        def recover_once(_index):
            return lab.coordinator.recover(lab.request)

        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
            reports = list(pool.map(recover_once, range(8)))
        snapshot_ids = {report.snapshot_id for report in reports}
        self.assertEqual(len(snapshot_ids), 1)
        self.assertTrue(all(report.ok for report in reports))
        self.assertIs(lab.coordinator.completed[lab.request.request_id], reports[0])

    def test_repaired_snapshot_matches_complete_canonical_content(self):
        canonical = run_canonical_incident()
        lab = create_incident_lab(missing_segment=True)
        result = recover_missing_then_repair(lab)
        self.assertEqual(result["repaired"].snapshot_id, canonical.snapshot_id)


class FencingDirectTests(unittest.TestCase):
    def test_unknown_and_stale_connections_are_rejected(self):
        lab = create_incident_lab()
        stage_incident(lab)
        report = lab.coordinator.recover(lab.request)
        result = lab.coordinator.cluster.write_attempt("conn-old-residual-1", 100)
        self.assertFalse(result["accepted"])
        unknown = lab.coordinator.cluster.write_attempt("conn-does-not-exist", 100)
        self.assertFalse(unknown["accepted"])
        self.assertEqual(unknown["error"], "FENCE_VIOLATION")
        self.assertTrue(report.ok)


if __name__ == "__main__":
    unittest.main()
