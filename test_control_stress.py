import tempfile
import unittest
from pathlib import Path
import xml.etree.ElementTree as ET

from control_stress import Decision, demo_adapter, run, run_profile, write_junit


class ControlStressTests(unittest.TestCase):
    def test_demo_passes_and_counts_samples(self):
        result = run(demo_adapter, 4, 20, 50)
        self.assertTrue(result["passed"])
        self.assertEqual(result["requests"], 80)
        for row in result["scenarios"].values():
            self.assertEqual(row["samples"], 20)
            self.assertLessEqual(row["p95_ms"], row["p99_ms"])

    def test_wrong_decision_and_missing_audit(self):
        self.assertEqual(
            run(lambda *_: Decision(True, False), 4, 5, 50)
            ["scenarios"]["tenant_isolation"]["errors"],
            {"wrong_decision": 5},
        )
        self.assertEqual(
            run(lambda *_: Decision(False, False), 4, 5, 50)
            ["scenarios"]["tenant_isolation"]["errors"],
            {"missing_audit": 5},
        )

    def test_adapter_exception_and_invalid_contract(self):
        def broken(*_):
            raise RuntimeError("internal details")

        for adapter, outcome in [(broken, "adapter_error"), (lambda *_: None, "invalid_decision")]:
            result = run(adapter, 2, 3, 50)
            self.assertFalse(result["passed"])
            self.assertEqual(result["scenarios"]["authorized_read"]["errors"], {outcome: 3})

    def test_profile_has_unique_ids_and_junit_failures(self):
        ids = []

        def record(*inputs):
            ids.append(inputs[-1])
            return Decision(True, False)

        report = run_profile(record, [(1, 3), (4, 10)], 50, 123)
        self.assertEqual(sorted(ids), list(range(52)))
        self.assertFalse(report["passed"])
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "results.xml"
            write_junit(report, path)
            suite = ET.parse(path).getroot()
            self.assertEqual(suite.get("tests"), "8")
            self.assertEqual(suite.get("failures"), "6")


if __name__ == "__main__":
    unittest.main()
