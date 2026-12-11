import unittest

from postgres_pitr_timeline_validator.errors import ArchiveOverwriteError, TimelineConflictError, WALIntegrityError
from postgres_pitr_timeline_validator.limits import Limits
from postgres_pitr_timeline_validator.timeline import TimelineHistory
from postgres_pitr_timeline_validator.wal import (
    WAL_SEGMENT_BYTES,
    WALArchive,
    build_segment,
    make_record,
    parse_segment_name,
    segment_name,
    segment_no_for_lsn,
    verify_segment,
)
from postgres_pitr_timeline_validator.models import TimelineHistoryEntry


class WalNamingAndChecksumTests(unittest.TestCase):
    def test_segment_name_round_trip(self):
        name = segment_name(1, 16)
        self.assertEqual(name, "000000010000000000000010")
        self.assertEqual(parse_segment_name(name), (1, 16))
        self.assertEqual(segment_no_for_lsn(16 * WAL_SEGMENT_BYTES + 123), 16)

    def test_checksum_verifies_sealed_segment(self):
        segment = build_segment(
            1,
            7,
            [make_record(record_id="r1", timeline_id=1, lsn=7 * WAL_SEGMENT_BYTES + 10, record_type="COMMIT", xid=1)],
        )
        verify_segment(segment)
        self.assertEqual(len(segment.sha256), 64)

    def test_tampered_checksum_is_rejected(self):
        segment = build_segment(
            1,
            7,
            [make_record(record_id="r1", timeline_id=1, lsn=7 * WAL_SEGMENT_BYTES + 10, record_type="COMMIT", xid=1)],
        )
        tampered = type(segment)(**{**segment.__dict__, "sha256": "0" * 64})
        with self.assertRaises(WALIntegrityError):
            verify_segment(tampered)

    def test_invalid_segment_name_is_rejected(self):
        with self.assertRaises(WALIntegrityError):
            parse_segment_name("not-a-wal-name")


class ImmutableArchiveTests(unittest.TestCase):
    def setUp(self):
        self.archive = WALArchive(Limits())
        self.segment = build_segment(
            1,
            16,
            [make_record(record_id="r1", timeline_id=1, lsn=16 * WAL_SEGMENT_BYTES + 10, record_type="PAGE_UPDATE", page_id="p1")],
        )

    def test_identical_ingest_is_idempotent(self):
        self.assertIs(self.archive.put(self.segment), self.segment)
        self.assertIs(self.archive.put(self.segment), self.segment)
        self.assertEqual(len(self.archive.segments), 1)

    def test_different_content_same_name_cannot_overwrite(self):
        self.archive.put(self.segment)
        replacement = build_segment(
            1,
            16,
            [make_record(record_id="r2", timeline_id=1, lsn=16 * WAL_SEGMENT_BYTES + 99, record_type="PAGE_UPDATE", page_id="p2")],
        )
        with self.assertRaises(ArchiveOverwriteError):
            self.archive.put(replacement)
        self.assertEqual(self.archive.get(self.segment.name).sha256, self.segment.sha256)

    def test_pinned_segment_overwrite_error_includes_owner(self):
        self.archive.put(self.segment)
        self.archive.pin(self.segment.name, "recovery-1")
        replacement = build_segment(
            1,
            16,
            [make_record(record_id="r2", timeline_id=1, lsn=16 * WAL_SEGMENT_BYTES + 99, record_type="PAGE_UPDATE")],
        )
        try:
            self.archive.put(replacement)
        except ArchiveOverwriteError as error:
            self.assertEqual(error.details["pinned_by"], "recovery-1")
        else:
            self.fail("pinned overwrite must fail")

    def test_required_range_is_contiguous_and_availability_reports_missing(self):
        names = self.archive.required_segment_names(
            1, 14 * WAL_SEGMENT_BYTES + 0x100, 16 * WAL_SEGMENT_BYTES + 0xF00
        )
        self.assertEqual(names, (segment_name(1, 14), segment_name(1, 15), segment_name(1, 16)))
        missing, invalid = self.archive.availability(names)
        self.assertEqual(missing, list(names))
        self.assertEqual(invalid, [])


class TimelineHistoryTests(unittest.TestCase):
    def test_parent_chain_and_duplicate_history(self):
        history = TimelineHistory(Limits())
        root = TimelineHistoryEntry(1, 0, 0, "root", "", "root-digest", "t", "node")
        promoted = TimelineHistoryEntry(2, 1, 1000, "pitr", "00000002.history", "two-digest", "t", "node")
        history.add(root)
        history.add(promoted)
        self.assertEqual([entry.timeline_id for entry in history.chain(2)], [1, 2])
        self.assertEqual(history.add(promoted).digest, "two-digest")

    def test_missing_parent_is_conflict(self):
        history = TimelineHistory(Limits())
        with self.assertRaises(TimelineConflictError):
            history.add(TimelineHistoryEntry(2, 1, 1000, "orphan", "00000002.history", "d", "t", "node"))

    def test_same_timeline_different_digest_is_conflict(self):
        history = TimelineHistory(Limits())
        history.add(TimelineHistoryEntry(1, 0, 0, "root", "", "d1", "t", "node"))
        with self.assertRaises(TimelineConflictError):
            history.add(TimelineHistoryEntry(1, 0, 0, "different", "", "d2", "t", "node"))


if __name__ == "__main__":
    unittest.main()
