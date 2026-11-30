"""Exercise an application-owned security decision adapter in process."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
import importlib
import itertools
import json
import math
from pathlib import Path
import statistics
import time


@dataclass(frozen=True)
class Scenario:
    name: str
    role: str
    same_tenant: bool
    dependency_available: bool
    allowed: bool
    audit_required: bool


SCENARIOS = (
    Scenario("authorized_read", "reader", True, True, True, False),
    Scenario("missing_role", "guest", True, True, False, True),
    Scenario("tenant_isolation", "reader", False, True, False, True),
    Scenario("dependency_outage", "reader", True, False, False, True),
)


@dataclass(frozen=True)
class Decision:
    allowed: bool
    audited: bool


def run(adapter, workers, rounds, max_p95_ms):
    def exercise(job):
        request_id, scenario = job
        start = time.perf_counter_ns()
        try:
            # Pass inputs only. The adapter never receives the expected result.
            decision = adapter(
                scenario.role, scenario.same_tenant,
                scenario.dependency_available, request_id,
            )
            if not isinstance(decision, Decision) or (
                type(decision.allowed) is not bool or type(decision.audited) is not bool
            ):
                outcome = "invalid_decision"
            elif decision.allowed != scenario.allowed:
                outcome = "wrong_decision"
            elif scenario.audit_required and not decision.audited:
                outcome = "missing_audit"
            else:
                outcome = "pass"
        except Exception:
            outcome = "adapter_error"
        elapsed_ms = (time.perf_counter_ns() - start) / 1_000_000
        return scenario.name, outcome, elapsed_ms

    samples = {scenario.name: [] for scenario in SCENARIOS}
    errors = {scenario.name: {} for scenario in SCENARIOS}
    jobs = enumerate(itertools.chain.from_iterable(itertools.repeat(SCENARIOS, rounds)))
    with ThreadPoolExecutor(max_workers=workers) as executor:
        for name, outcome, elapsed_ms in executor.map(exercise, jobs):
            samples[name].append(elapsed_ms)
            if outcome != "pass":
                errors[name][outcome] = errors[name].get(outcome, 0) + 1

    report = {"workers": workers, "rounds": rounds, "max_p95_ms": max_p95_ms, "scenarios": {}}
    for name, observations in samples.items():
        ordered = sorted(observations)
        p95 = ordered[math.ceil(len(ordered) * 0.95) - 1]
        report["scenarios"][name] = {
            "samples": len(ordered),
            "median_ms": statistics.median(ordered),
            "p95_ms": p95,
            "max_ms": ordered[-1],
            "errors": errors[name],
            "passed": not errors[name] and p95 <= max_p95_ms,
        }
    report["passed"] = all(row["passed"] for row in report["scenarios"].values())
    return report


def demo_adapter(role, same_tenant, dependency_available, request_id):
    allowed = role == "reader" and same_tenant and dependency_available
    return Decision(allowed, audited=not allowed)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--adapter", help="Trusted local Python callable as module:function")
    parser.add_argument("--workers", type=int, default=16, choices=range(1, 65),
                        metavar="1..64")
    parser.add_argument("--rounds", type=int, default=250, choices=range(1, 10_001),
                        metavar="1..10000")
    parser.add_argument("--max-p95-ms", type=float, default=50)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if not math.isfinite(args.max_p95_ms) or args.max_p95_ms <= 0:
        parser.error("--max-p95-ms must be finite and positive")
    adapter = demo_adapter
    if args.adapter:
        module, separator, function = args.adapter.partition(":")
        if not module or not separator or not function:
            parser.error("--adapter must use module:function")
        try:
            adapter = getattr(importlib.import_module(module), function)
        except (ImportError, AttributeError) as exc:
            parser.error(f"could not load adapter: {exc}")
        if not callable(adapter):
            parser.error("adapter must be callable")
    report = run(adapter, args.workers, args.rounds, args.max_p95_ms)
    report["adapter"] = args.adapter or "built-in simulation"
    output = json.dumps(report, indent=2) + "\n"
    if args.output:
        args.output.write_text(output, encoding="utf-8")
    print(output, end="")
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    # Invoke with python -m control_stress so adapters share the Decision class.
    from control_stress import main as run_cli

    raise SystemExit(run_cli())
