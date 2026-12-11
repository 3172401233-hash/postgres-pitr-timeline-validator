import io
import json
import contextlib
import tempfile
import unittest
from pathlib import Path

from postgres_pitr_timeline_validator.acceptance import run_acceptance
from postgres_pitr_timeline_validator.cli import main


class AcceptanceReportTests(unittest.TestCase):
    def test_acceptance_matrix_writes_valid_passing_report(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "nested" / "acceptance.json"
            report = run_acceptance(output, chaos_cases=5)
            self.assertTrue(report["ok"], report["summary"]["failed_checks"])
            self.assertTrue(output.exists())
            loaded = json.loads(output.read_text(encoding="utf-8"))
            self.assertTrue(loaded["ok"])
            self.assertEqual(loaded["summary"]["chaos_passed"], 5)
            self.assertTrue(all(check["ok"] for check in loaded["checks"]))
            self.assertIn("snap_", loaded["summary"]["canonical_snapshot_id"])

    def test_cli_demo_json(self):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            code = main(["demo", "--json"])
        self.assertEqual(code, 0)
        payload = json.loads(output.getvalue())
        self.assertTrue(payload["ok"])
        self.assertEqual(payload["final_timeline_id"], 2)

    def test_cli_acceptance_command(self):
        with tempfile.TemporaryDirectory() as directory:
            output = str(Path(directory) / "report.json")
            captured = io.StringIO()
            with contextlib.redirect_stdout(captured):
                code = main(["acceptance", "--output", output, "--chaos-cases", "2"])
            self.assertEqual(code, 0, captured.getvalue())
            self.assertTrue(Path(output).exists())

    def test_cli_benchmark(self):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            code = main(["benchmark", "--iterations", "1000"])
        self.assertEqual(code, 0)
        payload = json.loads(output.getvalue())
        self.assertGreaterEqual(payload["throughput_ratio"], 0.8)
        self.assertLessEqual(payload["p99_ratio"], 1.15)


if __name__ == "__main__":
    unittest.main()
