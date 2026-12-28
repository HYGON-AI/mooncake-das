"""M13 decisions over verified M08 reports, keeping each scenario separate."""

import math

from server_report import END, FULL, METHODS, READS, START

REVOKE = "BatchPutRevokeV2"
NORMAL_LIMITS = {READS[0]: 20, READS[1]: 20, START: 100, END: 100}
LIMITS = {**NORMAL_LIMITS, REVOKE: 100}
CONDITIONS = (
    "clients",
    "workers",
    "batch_size",
    "value_bytes",
    "key_size",
    "window",
    "interval_us",
)
FIELDS = (
    "mean_ms",
    "p99_ms",
    "p999_ms",
    "samples",
    "timeout_rate",
    "failures",
    "business_errors",
    "rpc_per_s",
)


def _changes(a, b):
    return {
        k: [a.get(k), b.get(k)]
        for k in sorted(a.keys() | b.keys())
        if a.get(k) != b.get(k)
    }


def _valid(stats):
    mean = stats.get("mean_ms")
    outcomes = stats.get("outcomes", {})
    return (
        stats.get("samples", 0) > 0
        and (outcomes.get("Success", 0) or outcomes.get("Miss", 0))
        and not stats.get("missing_keys")
        and mean is not None
        and math.isfinite(mean)
        and mean >= 0
    )


def _assess(run):
    """Keep control traffic and incomplete samples out of normal grades."""
    scenario = run["scenario"]
    kind = run["run_kind"]
    phase = run["phases"]["measure"]
    server = run["server"]
    issues, notes = [], []
    env = run["environment"]
    flags = env.get("server_config") or {}
    if env.get("queue_model") not in ("per_lane", "shared"):
        issues.append("unverified write queue model")
    for key in ("write_lanes", "write_lane_queue_size"):
        if type(flags.get(key)) is not int or flags[key] <= 0:
            issues.append(f"unverified {key}")
    eligible = ()
    if kind == "normal" and scenario in ("read", "write", "mixed"):
        eligible = NORMAL_LIMITS
    elif kind == "revoke" and scenario == "revoke":
        eligible = (REVOKE,)
    elif kind == "queue_pressure":
        isolation = server.get("isolation", {})
        notes.append("queue pressure")
        if not isolation.get("confirmed") or not isolation.get("progress"):
            issues.append("queue saturation or progress unconfirmed")
    else:
        notes.append("outside normal measurement")

    if eligible:
        if server.get("complete") is False:
            issues.append("partial server coverage")
        if any(m.get(FULL) for m in server.get("methods", {}).values()):
            notes.append("queue full in control run")
        for key in ("batches", "keys"):
            stats = phase[key]
            if stats["accuracy"] != 1 or stats["failed"]:
                issues.append(f"incomplete {key}")

    methods = {}
    planned = phase.get("planned_methods")
    correct = not issues
    for method in eligible:
        stats = phase["methods"].get(method, {})
        # A pure Get plan does not require Exist. A planned but missing
        # request must remain unverified even if another run has samples.
        if planned is not None and method not in planned:
            continue
        mean = stats.get("mean_ms")
        status = "unverified"
        if not _valid(stats):
            issues.append(f"incomplete {method}")
        elif not notes:
            if mean > LIMITS[method]:
                status = "exceeded"
            elif correct:
                status = "passed"
        methods[method] = {"status": status, "mean_ms": mean}
    if eligible and not methods:
        issues.append("no planned methods")
    return methods, issues, notes


def compare(before, after):
    """Deltas are B minus A. Positive improvement means lower mean latency."""
    scenarios = before["scenario"], after["scenario"]
    pressure = scenarios == ("read", "start_full")
    a, b = before["manifest"], after["manifest"]
    if not pressure and a != b:
        raise ValueError("baseline and run have different inputs")
    env = _changes(before["environment"], after["environment"])
    versions = _changes(before["versions"], after["versions"])
    issues, notes = [], []
    if env:
        notes.append("environment changed")
    if "etcd_sha256" in versions:
        notes.append("etcd changed")
    if pressure:
        notes.append("different workloads")
    eligible = set(LIMITS)
    for side, run in (("A", before), ("B", after)):
        methods, errors, controls = _assess(run)
        eligible.intersection_update(methods)
        issues.extend(f"{side}: {e}" for e in errors)
        notes.extend(f"{side}: {n}" for n in controls)
    status = "reference_only" if notes else "comparable"
    if issues:
        status = "insufficient"

    def pair(method):
        x = before["phases"]["measure"]["methods"].get(method, {})
        y = after["phases"]["measure"]["methods"].get(method, {})
        delta = {}
        for field in ("p99_ms",) if pressure else FIELDS:
            left, right = x.get(field), y.get(field)
            known = left is not None and right is not None
            delta[field] = right - left if known else None
        decision = status
        reasons = issues + notes
        if not _valid(x) or not _valid(y):
            decision = "insufficient"
            reasons.append("missing or incomplete RPC samples")
        elif method not in eligible and decision == "comparable":
            decision = "reference_only"
            reasons.append("outside planned measurement")
        improvement = None
        if decision == "comparable" and x["mean_ms"] > 0:
            improvement = -100 * delta["mean_ms"] / x["mean_ms"]
        return {
            "before": x,
            "after": y,
            "delta": delta,
            "status": decision,
            "reasons": reasons,
            "mean_improvement_pct": improvement,
        }

    methods = {m: pair(m) for m in (READS if pressure else METHODS)}
    result = {
        "kind": "read_vs_start_full" if pressure else "same_input",
        "baseline_sha256": a["sha256"],
        "config_changes": _changes(a["config"], b["config"]),
        "version_changes": versions,
        "environment_changes": env,
        "status": status,
        "reasons": issues + notes,
        "methods": methods,
        "deltas": {m: item["delta"] for m, item in methods.items()},
    }
    if "gc_enabled" in env:
        result["gc_effect"] = _gc_effect(before, after, result)
    return result


def _gc_effect(before, after, result):
    """Keep the GC experiment distinct from a new version's speedup."""
    env = result["environment_changes"]
    if env.get("gc_enabled") != [False, True]:
        return {"status": "unverified", "reason": "need GC off then on"}
    evidence = after.get("capacity", {}).get("gc", {})
    comparable = (
        len(env) == 1
        and not result["version_changes"]
        and result["kind"] == "same_input"
        and all(not any(_assess(r)[1:]) for r in (before, after))
        and evidence.get("status") == "observed"
    )
    return {
        "status": "observed" if comparable else "unverified",
        "gc": evidence,
        "on_minus_off": result["deltas"] if comparable else None,
    }


def _verdict(states):
    if "exceeded" in states:
        return "exceeded"
    if states and all(s == "passed" for s in states):
        return "passed"
    return "unverified"


def summarize(reports):
    """Check all five limits for one candidate without pooling scenarios."""
    runs = []
    reference = None
    reasons = []
    for run in reports:
        methods, issues, notes = _assess(run)
        if methods and not notes:
            config = run["manifest"]["config"]
            state = {
                "versions": run["versions"],
                "environment": run["environment"],
                "config": {k: config[k] for k in CONDITIONS},
            }
            if reference is None:
                reference = state
            for key, values in state.items():
                for field in _changes(reference[key], values):
                    message = f"different candidate {key}.{field}"
                    if message not in reasons:
                        reasons.append(message)
        runs.append(
            {
                "scenario": run["scenario"],
                "run_kind": run["run_kind"],
                "coverage": run.get("coverage"),
                "capacity": run.get("capacity"),
                "fault": run.get("fault"),
                "environment": run["environment"],
                "versions": run["versions"],
                "measure": run["phases"]["measure"],
                "sha256": run["manifest"]["sha256"],
                "methods": methods,
                "reasons": issues + notes,
            }
        )

    methods = {}
    for name, limit in LIMITS.items():
        tested = (r["methods"] for r in runs if name in r["methods"])
        states = [m[name]["status"] for m in tested]
        methods[name] = {"limit_ms": limit, "status": _verdict(states)}
    totals = [m["status"] for m in methods.values()]
    if reasons:
        totals.append("unverified")
    return {
        "status": _verdict(totals),
        "methods": methods,
        "runs": runs,
        "reasons": reasons,
    }
