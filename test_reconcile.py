import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from reconcile import reconcile


class ReconciliationTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.paths = {source: self.root / f"{source}.csv" for source in ("processor", "bank", "ledger")}
        self.output = self.root / "exceptions.jsonl"

    def write(self, source, records):
        self.paths[source].write_text("reference,currency,amount_minor\n" + records)

    def test_reports_exceptions_without_double_counting(self):
        self.write("processor", "match,USD,-100\nshort,USD,500\nmissing,USD,20\nfx,USD,2\ndup,USD,8\n")
        self.write("bank", "match,USD,-100\nshort,USD,400\nfx,EUR,2\ndup,USD,8\ndup,USD,8\n")
        self.write("ledger", "match,USD,-100\nshort,USD,500\nmissing,USD,20\nfx,USD,2\ndup,USD,8\n")
        result = reconcile(self.paths, self.output)
        self.assertEqual(result["results"], {
            "matched": 1, "amount_mismatch": 1, "currency_mismatch": 1,
            "duplicate_reference": 1, "missing_source": 1,
        })
        findings = {row["reference"]: row for row in map(json.loads, self.output.read_text().splitlines())}
        self.assertEqual(findings["short"]["differences_from_processor_minor"], {"bank": -100, "ledger": 0})
        self.assertEqual(findings["missing"]["missing_sources"], ["bank"])
        self.assertEqual(findings["dup"]["sources"]["bank"], {"count": 2, "first_line": 5, "last_line": 6})
        self.assertIsNone(findings["fx"]["differences_from_processor_minor"])

    def test_sorted_and_unsorted_inputs_produce_the_same_findings(self):
        rows = {
            "processor": "a,USD,100\nb,USD,200\nc,USD,300\n",
            "bank": "a,USD,90\nb,USD,200\nb,USD,200\nc,USD,300\n",
            "ledger": "a,USD,100\nb,USD,200\nc,USD,300\n",
        }
        for source, records in rows.items():
            self.write(source, records)
        sorted_summary = reconcile(self.paths, self.output)
        sorted_findings = list(map(json.loads, self.output.read_text().splitlines()))

        # Keep the first exception in place so the fast pass writes it before restarting.
        self.write("processor", "a,USD,100\nc,USD,300\nb,USD,200\n")
        unsorted_summary = reconcile(self.paths, self.output)
        unsorted_findings = list(map(json.loads, self.output.read_text().splitlines()))

        self.assertEqual(unsorted_summary, sorted_summary)
        sorted_findings[1]["sources"]["processor"].update(first_line=4, last_line=4)
        self.assertEqual(unsorted_findings, sorted_findings)

    def test_invalid_input_preserves_previous_report(self):
        for source in self.paths:
            self.write(source, "A,USD,100\n")
        self.write("ledger", "A,USD,1.00\n")
        self.output.write_text("previous report\n")
        with self.assertRaises(ValueError):
            reconcile(self.paths, self.output)
        self.assertEqual(self.output.read_text(), "previous report\n")


if __name__ == "__main__":
    unittest.main()
