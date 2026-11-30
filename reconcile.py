"""Compare normalized settlement CSVs and emit evidence-backed exceptions."""
import argparse
import csv
from contextlib import closing
import json
from itertools import groupby
from pathlib import Path
import re
import sqlite3
import tempfile


SOURCES = ("processor", "bank", "ledger")
FIELDS = ("reference", "currency", "amount_minor")
CURRENCY = re.compile(r"[A-Z]{3}")
AMOUNT = re.compile(r"-?[0-9]{1,16}")
BATCH_SIZE = 10_000

SCHEMA = """
CREATE TABLE records (
    reference TEXT NOT NULL,
    source TEXT NOT NULL,
    currency TEXT NOT NULL,
    amount INTEGER NOT NULL,
    line INTEGER NOT NULL
);
"""

GROUPS = """
SELECT reference, source, COUNT(*), MIN(currency), MIN(amount),
       MIN(line), MAX(line)
FROM records
GROUP BY reference, source
ORDER BY reference, source
"""


def load_source(db, source, path):
    count = 0
    batch = []
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream, strict=True)
        if not reader.fieldnames or sorted(reader.fieldnames) != sorted(FIELDS):
            raise ValueError(f"{source}: expected exactly {', '.join(FIELDS)}")
        for row in reader:
            line = reader.line_num
            reference = row["reference"]
            currency = row["currency"]
            amount = row["amount_minor"]
            if (None in row or not reference or not reference.strip()
                    or not 1 <= len(reference) <= 128
                    or not CURRENCY.fullmatch(currency or "")
                    or not AMOUNT.fullmatch(amount or "")):
                raise ValueError(f"{source}: invalid record ending at line {line}")
            batch.append((reference, source, currency, int(amount), line))
            count += 1
            if len(batch) == BATCH_SIZE:
                db.executemany("INSERT INTO records VALUES (?, ?, ?, ?, ?)", batch)
                batch.clear()
        db.executemany("INSERT INTO records VALUES (?, ?, ?, ?, ?)", batch)
    return count


def classify(summaries):
    if any(row["count"] > 1 for row in summaries.values()):
        return "duplicate_reference", None
    if len(summaries) != len(SOURCES):
        return "missing_source", None
    if len({row["currency"] for row in summaries.values()}) > 1:
        return "currency_mismatch", None
    expected = summaries["processor"]["amount_minor"]
    differences = {
        source: summaries[source]["amount_minor"] - expected
        for source in ("bank", "ledger")
    }
    if any(differences.values()):
        return "amount_mismatch", differences
    return None, None


def scan(db, stream):
    counts = {"matched": 0}
    for reference, group in groupby(db.execute(GROUPS), key=lambda row: row[0]):
        summaries = {}
        for _, source, count, currency, amount, first, last in group:
            evidence = {"count": count, "first_line": first, "last_line": last}
            if count == 1:
                evidence.update(currency=currency, amount_minor=amount)
            summaries[source] = evidence
        reason, differences = classify(summaries)
        outcome = reason or "matched"
        counts[outcome] = counts.get(outcome, 0) + 1
        if reason:
            finding = {
                "reference": reference,
                "reason": reason,
                "sources": summaries,
                "missing_sources": [source for source in SOURCES if source not in summaries],
                "differences_from_processor_minor": differences,
            }
            stream.write(json.dumps(finding) + "\n")
    return counts


def reconcile(paths, output, work_dir=None):
    if output.resolve() in {path.resolve() for path in paths.values()}:
        raise ValueError("Output must be separate from the input files")
    with tempfile.TemporaryDirectory(dir=work_dir, prefix="sleight-") as directory:
        with closing(sqlite3.connect(Path(directory) / "settlements.sqlite")) as db:
            db.execute("PRAGMA temp_store=FILE")
            db.execute("PRAGMA cache_size=-16384")
            db.execute(SCHEMA)
            rows = {source: load_source(db, source, paths[source]) for source in SOURCES}
            db.execute("CREATE INDEX reference_source ON records(reference, source)")
            db.commit()
            with tempfile.NamedTemporaryFile(
                dir=output.parent, prefix=".sleight-", delete=False,
                mode="w", encoding="utf-8",
            ) as stream:
                temporary = Path(stream.name)
                try:
                    counts = scan(db, stream)
                    stream.close()
                    temporary.replace(output)
                finally:
                    temporary.unlink(missing_ok=True)
    return {"input_rows": rows, "results": counts}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for source in SOURCES:
        parser.add_argument(f"--{source}", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path, help="Exceptions as JSON Lines")
    parser.add_argument("--work-dir", type=Path, help="Directory for the temporary database")
    args = parser.parse_args()
    try:
        result = reconcile(
            {source: getattr(args, source) for source in SOURCES},
            args.output, args.work_dir,
        )
    except (ValueError, OSError, csv.Error, sqlite3.Error) as error:
        parser.exit(2, f"Reconciliation failed: {error}\n")
    print(json.dumps(result, indent=2))
    return int(any(count for name, count in result["results"].items() if name != "matched"))


if __name__ == "__main__":
    raise SystemExit(main())
