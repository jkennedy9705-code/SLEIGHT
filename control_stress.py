"""Exercise an application-owned security decision adapter in process."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
import importlib
from itertools import islice
import json
import math
import random
from pathlib import Path
import statistics
import time
import xml.etree.ElementTree as ET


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


PROFILES = {
    "smoke": ((1, 10),),
    "ramp": ((1, 100), (8, 250), (16, 500), (32, 750)),
    "spike": ((4, 100), (64, 500), (4, 100)),
}


def run(adapter, workers, rounds, max_p95_ms, *, seed=0, request_offset=0):
    rng = random.Random(seed)

    def workload():
        for _ in range(rounds):
            yield from rng.sample(SCENARIOS, len(SCENARIOS))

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
    jobs = enumerate(workload(), start=request_offset)
    started = time.perf_counter()
    # Bound outstanding work even on Python versions with eager executor.map.
    with ThreadPoolExecutor(max_workers=workers) as executor:
        while batch := list(islice(jobs, workers * 8)):
            for name, outcome, elapsed_ms in executor.map(exercise, batch):
                samples[name].append(elapsed_ms)
                if outcome != "pass":
                    errors[name][outcome] = errors[name].get(outcome, 0) + 1
    elapsed = time.perf_counter() - started
    total = rounds * len(SCENARIOS)
    report = {
        "workers": workers,
        "rounds": rounds,
        "max_p95_ms": max_p95_ms,
        "requests": total,
        "duration_seconds": elapsed,
        "requests_per_second": total / elapsed,
        "scenarios": {},
    }
    for name, observations in samples.items():
        ordered = sorted(observations)
        p95 = ordered[math.ceil(len(ordered) * 0.95) - 1]
        report["scenarios"][name] = {
            "samples": len(ordered),
            "median_ms": statistics.median(ordered),
            "p95_ms": p95,
            "p99_ms": ordered[math.ceil(len(ordered) * 0.99) - 1],
            "within_latency_budget": p95 <= max_p95_ms,
            "max_ms": ordered[-1],
            "errors": errors[name],
            "passed": not errors[name] and p95 <= max_p95_ms,
        }
    report["passed"] = all(row["passed"] for row in report["scenarios"].values())
    return report


def demo_adapter(role, same_tenant, dependency_available, request_id):
    allowed = role == "reader" and same_tenant and dependency_available
    return Decision(allowed, audited=not allowed)


def run_profile(adapter, phases, budget, seed):
    results = []
    offset = 0
    for workers, rounds in phases:
        phase = run(adapter, workers, rounds, budget, seed=seed + len(results),
                    request_offset=offset)
        results.append(phase)
        offset += phase["requests"]
    return {
        "schema_version": 2,
        "seed": seed,
        "requests": offset,
        "phases": results,
        "passed": all(phase["passed"] for phase in results),
    }


def write_junit(report, path):
    suite = ET.Element("testsuite", name="Faultmere")
    total = failures = 0
    for index, phase in enumerate(report["phases"], start=1):
        for name, row in phase["scenarios"].items():
            case = ET.SubElement(suite, "testcase", classname=f"phase_{index}", name=name)
            total += 1
            if not row["passed"]:
                failures += 1
                failure = ET.SubElement(case, "failure", message="Security or latency assertion failed")
                failure.text = json.dumps(row)
    suite.set("tests", str(total))
    suite.set("failures", str(failures))
    ET.ElementTree(suite).write(path, encoding="utf-8", xml_declaration=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--adapter", help="Trusted local Python callable as module:function")
    parser.add_argument("--workers", type=int, choices=range(1, 65),
                        metavar="1..64")
    parser.add_argument("--rounds", type=int, choices=range(1, 10_001),
                        metavar="1..10000")
    parser.add_argument("--max-p95-ms", type=float, default=50)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--junit", type=Path)
    parser.add_argument("--profile", choices=PROFILES)
    parser.add_argument("--seed", type=int, default=0)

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
    if args.profile and (args.workers is not None or args.rounds is not None):
        parser.error("--profile cannot be combined with --workers or --rounds")
    if args.output and args.junit and args.output.resolve() == args.junit.resolve():
        parser.error("--output and --junit must be different files")
    if args.profile:
        report = run_profile(adapter, PROFILES[args.profile], args.max_p95_ms, args.seed)
        report["profile"] = args.profile
    else:
        # Preserve the original single-run JSON fields for existing consumers.
        report = run(adapter, args.workers or 16, args.rounds or 250,
                     args.max_p95_ms, seed=args.seed)
        report.update(schema_version=2, seed=args.seed)
    if args.junit:
        write_junit(report if args.profile else {"phases": [report]}, args.junit)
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
