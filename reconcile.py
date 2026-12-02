"""Compare normalized settlement CSVs and emit evidence-backed exceptions."""
import argparse
import csv
from contextlib import ExitStack, closing
import json
from itertools import groupby
from operator import itemgetter
from pathlib import Path
import re
import sqlite3
import tempfile


SOURCES = ("processor", "bank", "ledger")
FIELDS = ("reference", "currency", "amount_minor")
CURRENCY = re.compile(r"[A-Z]{3}")
AMOUNT = re.compile(r"-?[0-9]{1,16}")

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


class UnsortedInput(Exception):
    """The streaming merge requires references in ascending order."""


def read_records(stream, source, counts, *, ordered=False):
    reader = csv.reader(stream, strict=True)
    header = next(reader, None)
    if not header or sorted(header) != sorted(FIELDS):
        raise ValueError(f"{source}: expected exactly {', '.join(FIELDS)}")
    get_fields = itemgetter(*(header.index(name) for name in FIELDS))
    previous = None
    for row in reader:
        if not row:
            continue
        line = reader.line_num
        if len(row) != len(FIELDS):
            raise ValueError(f"{source}: invalid record ending at line {line}")
        reference, currency, amount = get_fields(row)
        if (not reference.strip() or len(reference) > 128
                or not CURRENCY.fullmatch(currency) or not AMOUNT.fullmatch(amount)):
            raise ValueError(f"{source}: invalid record ending at line {line}")
        if ordered and previous is not None and reference < previous:
            raise UnsortedInput
        previous = reference
        counts[source] += 1
        yield reference, source, currency, int(amount), line


def load_source(db, source, path, counts):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        db.executemany("INSERT INTO records VALUES (?, ?, ?, ?, ?)",
                       read_records(stream, source, counts))


def source_groups(records):
    for reference, group in groupby(records, key=itemgetter(0)):
        _, source, currency, amount, first = next(group)
        count, last = 1, first
        for _, _, _, _, last in group:
            count += 1
        yield reference, source, count, currency, amount, first, last


def merge_sources(inputs):
    # Use one lookahead per source. Most references occur in all three files.
    streams = [source_groups(records) for records in inputs]
    current = [next(stream, None) for stream in streams]
    while current[0] is not None or current[1] is not None or current[2] is not None:
        processor, bank, ledger = current
        if (processor and bank and ledger
                and processor[0] == bank[0] == ledger[0]):
            yield processor[0], current
            current = [next(stream, None) for stream in streams]
            continue

        reference = min(row[0] for row in current if row is not None)
        entries = []
        for index, row in enumerate(current):
            if row is not None and row[0] == reference:
                entries.append(row)
                current[index] = next(streams[index], None)
        yield reference, entries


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


def scan(groups, stream):
    counts = {"matched": 0}
    for reference, entries in groups:
        if (len(entries) == 3 and entries[0][2] == entries[1][2] == entries[2][2] == 1
                and entries[0][3:5] == entries[1][3:5] == entries[2][3:5]):
            counts["matched"] += 1
            continue
        summaries = {}
        for _, source, count, currency, amount, first, last in sorted(entries, key=itemgetter(1)):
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
    rows = dict.fromkeys(SOURCES, 0)
    with tempfile.NamedTemporaryFile(
        dir=output.parent, prefix=".sleight-", delete=False,
        mode="w", encoding="utf-8",
    ) as stream:
        temporary = Path(stream.name)
        try:
            try:
                with ExitStack() as stack:
                    inputs = [
                        read_records(stack.enter_context(paths[source].open(
                            encoding="utf-8-sig", newline="")), source, rows, ordered=True)
                        for source in SOURCES
                    ]
                    counts = scan(merge_sources(inputs), stream)
            except UnsortedInput:
                # A late ordering change can leave partial findings in the temporary report.
                stream.seek(0)
                stream.truncate()
                rows = dict.fromkeys(SOURCES, 0)
                with tempfile.TemporaryDirectory(dir=work_dir, prefix="sleight-") as directory:
                    with closing(sqlite3.connect(Path(directory) / "settlements.sqlite")) as db:
                        db.execute("PRAGMA temp_store=FILE")
                        db.execute("PRAGMA cache_size=-16384")
                        db.execute(SCHEMA)
                        for source in SOURCES:
                            load_source(db, source, paths[source], rows)
                        db.execute("CREATE INDEX reference_source ON records(reference, source, currency, amount, line)")
                        db.commit()
                        groups = ((ref, list(group)) for ref, group in
                                  groupby(db.execute(GROUPS), key=itemgetter(0)))
                        counts = scan(groups, stream)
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
    parser.add_argument("--work-dir", type=Path, help="Directory for the temporary database used by unordered inputs")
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
