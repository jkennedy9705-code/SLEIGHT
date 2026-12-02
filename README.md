# SLEIGHT

**Put your controls under pressure**

<img src="assets/sleight.jpg" width="240" alt="SLEIGHT logo">

SLEIGHT is a dependency-free Python 3.11+ test runner for fintech engineering teams. Use synthetic fixtures to check whether account access, merchant isolation, and audit logging hold under load or during an authorization outage. The default demo runs 1,000 synthetic requests with up to 16 worker threads.

```bash
python -m control_stress --workers 16 --rounds 250 --output report.json
```

| Scenario | Expected result |
| --- | --- |
| Authorized read | Allow |
| Missing role | Deny and record an audit event |
| Cross-tenant read | Deny and record an audit event |
| Authorization dependency unavailable | Deny and record an audit event |

The JSON report includes median, p95 and maximum adapter latency per scenario, plus counts of wrong decisions, missing audit events, invalid responses and adapter errors. Exit status 1 means at least one security assertion failed or a scenario exceeded the p95 budget. Timing covers adapter execution, excluding time waiting for a worker.

## Connect your application

Add a trusted Python module exposing a thread-safe function with this signature:

```python
from control_stress import Decision

def evaluate(role: str, same_tenant: bool, dependency_available: bool,
             request_id: int) -> Decision:
    # Build isolated synthetic account and resource fixtures.
    # Call your app's authorization function with a fake dependency.
    # Check the in-memory audit sink for this request_id before returning.
    ...
```

Return `Decision(allowed=<bool>, audited=<bool>)` using the observed application result and audit event. Use the request ID to correlate events across concurrent requests and isolate fixtures. Keep the adapter and its dependencies local and use synthetic data. The built-in simulation uses a reference policy and simulates the audit result.

```bash
python -m control_stress --adapter my_adapter:evaluate --output report.json
```

The included GitHub Actions workflow runs the regression suite and ramp profile, then attaches JSON and JUnit reports. Point the workflow at your adapter to gate changes against your application's policy. The runner measures whichever controls your adapter invokes. End-to-end deployment behavior and external service performance are outside its scope.

## Load profiles and CI reports

| Profile | Workers by phase | Synthetic requests |
| --- | --- | --- |
| `smoke` | 1 | 40 |
| `ramp` | 1 → 8 → 16 → 32 | 6,400 |
| `spike` | 4 → 64 → 4 | 2,800 |

```bash
python -m control_stress --profile spike --seed 42 --output report.json --junit report.xml
python -m unittest -v
```

The seed controls scenario order. Thread scheduling and latency vary by run. A profile reports
latency through p99, per-phase throughput, and whether each scenario stayed within its p95
budget. Throughput includes worker scheduling and result collection. Each phase completes
before the next starts. Set timeouts in any local dependency adapters you control.

## Settlement reconciliation

SLEIGHT’s goal is zero unresolved discrepancies. The local runner compares
normalized processor, bank, and ledger exports and writes an exception queue.
Use the same reference, currency, sign convention, and level of detail across
the three sources. Keep the original exports for review.

Each UTF-8 CSV must have these columns:

```csv
reference,currency,amount_minor
SET-217,USD,84215000
```

```bash
python -m reconcile --processor processor.csv --bank bank.csv \
  --ledger ledger.csv --output exceptions.jsonl
```

Amounts use signed integers in the currency’s minor unit. The runner compares
one row per reference per source. It flags missing sources, duplicate
references, differing currencies, and differing amounts. Findings include
source names and physical line numbers. Duplicate references include the count
and first and last line for review. A matching reference clears only the checks
in this runner. Normalize split settlements and grouped postings before use.

For fastest processing, export all three CSVs in ascending text order by
reference. The runner merges ordered inputs directly and streams exceptions to
the output file. It automatically restarts with a temporary SQLite database if
any input is out of order. Use `--work-dir` to choose where that database and
index are stored. Review the JSON summary on stdout.
Exit codes are 0 for no exceptions, 1 for exceptions requiring review, and 2
for invalid input or processing failure.

A local benchmark processed 1.2 million synthetic rows and detected all 40
planted amount mismatches. Production exports will vary in format, size, and
processing time.
