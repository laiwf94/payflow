#!/usr/bin/env python3
"""Turns bench/run.sh's raw runs into one result: the median and spread of each metric per rate.

    bench/summarize.py env.json runs.jsonl --output result.json   # writes the result, prints a table
    bench/summarize.py result.json                                  # prints the table of a saved result

Spread is (max - min) / median, in percent, over the repetitions of one rate. With five runs the
median ignores the two most extreme and the spread shows how far apart they were, which is what a
reader needs to judge whether a difference between two builds is real.

Standard library only.
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
from typing import Any, Iterable

SCHEMA = 1

# (key, heading, unit, whether higher is better)
METRICS: list[tuple[str, str, str, bool]] = [
    ("throughput", "orders/s", "", True),
    ("api_p50_ms", "api p50", " ms", False),
    ("api_p99_ms", "api p99", " ms", False),
    ("saga_p50_ms", "saga p50", " ms", False),
    ("saga_p99_ms", "saga p99", " ms", False),
    ("commits_per_order", "commits/order", "", False),
    # Since the relay-mode comparison; a result from before has none and shows "-".
    ("outbox_updates_per_order", "outbox upd/order", "", False),
    ("wal_kb_per_order", "WAL kB/order", "", False),
]


def stats(values: Iterable[float | None]) -> dict[str, Any] | None:
    """Median, min, max and spread of the values that are present, or None if none is."""
    present = [float(v) for v in values if v is not None]
    if not present:
        return None
    median = statistics.median(present)
    low, high = min(present), max(present)
    spread = (high - low) / abs(median) * 100 if median else 0.0
    return {
        "median": round(median, 2),
        "min": round(low, 2),
        "max": round(high, 2),
        "spread_pct": round(spread, 1),
        "n": len(present),
    }


def summarize(env: dict[str, Any], runs: list[dict[str, Any]]) -> dict[str, Any]:
    """The result document: environment, every run, and per rate the stats of each metric."""
    rates = sorted({int(r["rate"]) for r in runs})
    summary: dict[str, Any] = {}
    for rate in rates:
        mine = [r for r in runs if int(r["rate"]) == rate]
        entry: dict[str, Any] = {
            "runs": len(mine),
            "completed": sum(int(r["completed"]) for r in mine),
            "unfinished": sum(int(r.get("unfinished") or 0) for r in mine),
            "api_errors": sum(int(r.get("api_errors") or 0) for r in mine),
        }
        for key, _, _, _ in METRICS:
            entry[key] = stats(r.get(key) for r in mine)
        summary[str(rate)] = entry
    return {"schema": SCHEMA, "environment": env, "runs": runs, "summary": summary}


def read_jsonl(path: str) -> list[dict[str, Any]]:
    with open(path, encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


def fmt(value: float | None, unit: str = "") -> str:
    if value is None:
        return "-"
    if abs(value) >= 100:
        return f"{value:,.0f}{unit}"
    return f"{value:.1f}{unit}" if abs(value) >= 10 else f"{value:.2f}{unit}"


def cell(s: dict[str, Any] | None, unit: str) -> str:
    if s is None:
        return "-"
    return f"{fmt(s['median'], unit)} ±{s['spread_pct']:.0f}%"


def describe(env: dict[str, Any]) -> str:
    machine = env.get("machine", {})
    versions = env.get("versions", {})
    settings = env.get("settings", {})
    build = env.get("build", {})
    commit = str(build.get("commit", "?"))[:10] + (" (dirty)" if build.get("dirty") else "")
    lines = [
        f"{env.get('label', '?')} at {commit}, started {env.get('started', '?')}",
        f"{machine.get('cpu', '?')}, {machine.get('cores', '?')} cores, "
        f"{machine.get('memory_gib', '?')} GiB, {machine.get('os', '?')}"
        + (f", {machine['virtualization']}" if machine.get("virtualization") not in (None, "", "none", "unknown") else ""),
        f"{versions.get('java', '?')}; Postgres {versions.get('postgres', '?')}; "
        f"Redpanda {versions.get('redpanda', '?')}; k6 {versions.get('k6', '?')}",
        f"{settings.get('runs', '?')} runs of {settings.get('duration', '?')} per rate after "
        f"{settings.get('warmup', '?')} at {settings.get('warmup_rate', '?')}/s; pool "
        f"{settings.get('db_pool', '?')}, synchronous_commit {settings.get('synchronous_commit', '?')}"
        + (", Postgres on tmpfs" if settings.get("pg_tmpfs") else "")
        + (f", wal_level {settings['wal_level']}" if settings.get("wal_level") else "")
        + (f"; relay {settings['relay_mode']}" if settings.get("relay_mode") else "")
        + (f"; idle {env['idle_commits_per_s']} commits/s" if "idle_commits_per_s" in env else ""),
    ]
    return "\n".join(lines)


def table(result: dict[str, Any]) -> str:
    """The result as text: median ±spread per rate and metric, with run counts and failures."""
    headings = ["rate", "runs", "completed"] + [h for _, h, _, _ in METRICS] + ["notes"]
    rows = []
    for rate, entry in sorted(result["summary"].items(), key=lambda kv: int(kv[0])):
        notes = []
        if entry.get("api_errors"):
            notes.append(f"{entry['api_errors']} API errors")
        if entry.get("unfinished"):
            notes.append(f"{entry['unfinished']} unfinished")
        rows.append(
            [f"{rate}/s", str(entry["runs"]), f"{entry['completed']:,}"]
            + [cell(entry.get(key), unit) for key, _, unit, _ in METRICS]
            + ["; ".join(notes)]
        )
    widths = [max(len(h), *(len(r[i]) for r in rows)) if rows else len(h) for i, h in enumerate(headings)]
    out = [describe(result.get("environment", {})), ""]
    out.append("  ".join(h.ljust(w) for h, w in zip(headings, widths)).rstrip())
    for r in rows:
        out.append("  ".join(c.ljust(w) for c, w in zip(r, widths)).rstrip())
    return "\n".join(out)


def load_result(path: str) -> dict[str, Any]:
    with open(path, encoding="utf-8") as f:
        result = json.load(f)
    if result.get("schema") != SCHEMA or "summary" not in result:
        raise ValueError(f"{path} is not a bench/run.sh result (schema {SCHEMA})")
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("env_or_result", help="env.json with RUNS, or a saved result.json alone")
    parser.add_argument("runs", nargs="?", help="runs.jsonl, one JSON object per run")
    parser.add_argument("--output", help="where to write the result document")
    args = parser.parse_args(argv)
    try:
        if args.runs is None:
            result = load_result(args.env_or_result)
        else:
            with open(args.env_or_result, encoding="utf-8") as f:
                env = json.load(f)
            result = summarize(env, read_jsonl(args.runs))
    except (OSError, ValueError, KeyError) as e:
        print(f"summarize: {e}", file=sys.stderr)
        return 2
    if args.output:
        with open(args.output, "w", encoding="utf-8") as f:
            json.dump(result, f, indent=2)
            f.write("\n")
    print(table(result))
    return 0


if __name__ == "__main__":
    sys.exit(main())
