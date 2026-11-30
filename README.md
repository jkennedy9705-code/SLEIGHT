# VORR

![VORR wordmark](assets/vorr.png)

A dependency-free Python 3.11+ runner for stress testing application security decisions in process. The default demo runs 1,000 synthetic requests with up to 16 worker threads.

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

The included GitHub Actions workflow runs the demo and attaches its JSON report. Point the workflow at your adapter to gate changes against your application's policy. The runner measures whichever controls your adapter invokes. End-to-end deployment behavior and external service performance are outside its scope.
