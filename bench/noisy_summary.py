#!/usr/bin/env python3
"""Turns bench/noisy.sh's raw runs into one result and checks the fairness bound.

    bench/noisy_summary.py env.json runs.jsonl --output result.json   # writes the result, checks it
    bench/noisy_summary.py result.json                                  # prints and checks a saved one

Per variant (solo, noisy, slow) and merchant: the median and spread over the runs of saga p50, p99
and max, and the totals of orders created, refused by the rate limit, completed and not.

The bound, from env.json's "bound": next to the noisy merchant, every quiet merchant's median saga
p99 is at most max_ratio times its solo median p99 plus slack_ms, and in every run every order a
quiet merchant created completed, no request failed, and nothing was left in the saga. The noisy
merchant is held to nothing beyond no failed requests: being refused and waiting is its share.
Exits 1 when the bound does not hold, 2 on unreadable input.

Standard library only.
"""

from __future__ import annotations

import argparse
import json
import sys
from typing import Any

from summarize import fmt, read_jsonl, stats

SCHEMA = 1
KIND = "noisy"
LATENCIES = ("saga_p50_ms", "saga_p99_ms", "saga_max_ms")
COUNTS = ("created", "rate_limited", "failed", "completed", "not_completed")


def summarize(env: dict[str, Any], runs: list[dict[str, Any]]) -> dict[str, Any]:
    """The result document: environment, every run, per variant and merchant the stats, the check."""
    variants = list(dict.fromkeys(r["variant"] for r in runs))
    summary: dict[str, Any] = {}
    for variant in variants:
        mine = [r for r in runs if r["variant"] == variant]
        merchants = sorted({m for r in mine for m in r.get("merchants", {})})
        entry: dict[str, Any] = {
            "runs": len(mine),
            "unfinished": sum(int(r.get("unfinished") or 0) for r in mine),
            "merchants": {},
        }
        for m in merchants:
            rows = [r["merchants"][m] for r in mine if m in r.get("merchants", {})]
            per: dict[str, Any] = {"runs": len(rows)}
            for key in COUNTS:
                per[key] = sum(int(row.get(key) or 0) for row in rows)
            for key in LATENCIES:
                per[key] = stats(row.get(key) for row in rows)
            entry["merchants"][m] = per
        summary[variant] = entry
    result = {"schema": SCHEMA, "kind": KIND, "environment": env, "runs": runs, "summary": summary}
    result["check"] = check(result)
    return result


def check(result: dict[str, Any]) -> dict[str, Any]:
    """Whether the bound holds: a list of comparisons, a list of problems, and the verdict."""
    env = result.get("environment", {})
    settings = env.get("settings", {})
    bound = env.get("bound", {})
    ratio = float(bound.get("max_ratio", 2))
    slack = float(bound.get("slack_ms", 100))
    quiet = sorted(settings.get("quiet", {}))
    noisy = sorted(settings.get("noisy", {}))
    summary = result["summary"]
    problems: list[str] = []
    comparisons: list[dict[str, Any]] = []

    for r in result["runs"]:
        where = f"{r['variant']} run {r['repetition']}"
        if r.get("unfinished"):
            problems.append(f"{where}: {r['unfinished']} orders still in the saga")
        for m, row in sorted(r.get("merchants", {}).items()):
            if row.get("failed"):
                problems.append(f"{where}: {m} had {row['failed']} failed requests")
            if m in quiet:
                if row.get("not_completed"):
                    problems.append(f"{where}: {m} had {row['not_completed']} orders that did not complete")
                if row.get("created") is not None and row.get("completed") != row.get("created"):
                    problems.append(
                        f"{where}: {m} created {row.get('created')} orders, {row.get('completed')} completed"
                    )
        for m in quiet + (noisy if r["variant"] != "solo" else []):
            if m not in r.get("merchants", {}):
                problems.append(f"{where}: no orders from {m}")

    solo = summary.get("solo")
    if solo is None:
        problems.append("no solo runs to compare with")
    for variant, entry in summary.items():
        if variant == "solo" or solo is None:
            continue
        for m in quiet:
            base = (solo["merchants"].get(m) or {}).get("saga_p99_ms")
            here = (entry["merchants"].get(m) or {}).get("saga_p99_ms")
            if base is None or here is None:
                problems.append(f"{variant}: no saga p99 for {m}")
                continue
            limit = round(ratio * base["median"] + slack, 1)
            ok = here["median"] <= limit
            comparisons.append({
                "variant": variant, "merchant": m, "solo_p99_ms": base["median"],
                "p99_ms": here["median"], "limit_ms": limit, "ratio": round(here["median"] / base["median"], 2)
                if base["median"] else None, "ok": ok,
            })
            if not ok:
                problems.append(
                    f"{variant}: {m} saga p99 {here['median']} ms is over {limit} ms "
                    f"({ratio:g} x solo {base['median']} ms + {slack:g} ms)"
                )
    return {"max_ratio": ratio, "slack_ms": slack, "comparisons": comparisons,
            "problems": problems, "ok": not problems}


def cell(s: dict[str, Any] | None) -> str:
    if s is None:
        return "-"
    return f"{fmt(s['median'], ' ms')} ±{s['spread_pct']:.0f}%"


def table(result: dict[str, Any]) -> str:
    env = result.get("environment", {})
    machine = env.get("machine", {})
    settings = env.get("settings", {})
    build = env.get("build", {})
    commit = str(build.get("commit", "?"))[:10] + (" (dirty)" if build.get("dirty") else "")
    out = [
        f"{env.get('label', '?')} at {commit}, started {env.get('started', '?')}",
        f"{machine.get('cpu', '?')}, {machine.get('cores', '?')} cores, {machine.get('memory_gib', '?')} GiB",
        f"quiet {settings.get('quiet', {})}, noisy {settings.get('noisy', {})}, "
        f"{settings.get('runs', '?')} runs of {settings.get('duration', '?')}, slow provider "
        f"+{settings.get('slow_ms', '?')} ms",
        "",
    ]
    headings = ["variant", "merchant", "created", "429s", "completed", "saga p50", "saga p99", "saga max"]
    rows = []
    for variant, entry in result["summary"].items():
        for m, per in entry["merchants"].items():
            rows.append([variant, m, f"{per['created']:,}", f"{per['rate_limited']:,}", f"{per['completed']:,}",
                         cell(per["saga_p50_ms"]), cell(per["saga_p99_ms"]), cell(per["saga_max_ms"])])
    widths = [max(len(h), *(len(r[i]) for r in rows)) if rows else len(h) for i, h in enumerate(headings)]
    out.append("  ".join(h.ljust(w) for h, w in zip(headings, widths)).rstrip())
    for r in rows:
        out.append("  ".join(c.ljust(w) for c, w in zip(r, widths)).rstrip())
    c = result["check"]
    out.append("")
    out.append(f"bound: quiet saga p99 <= {c['max_ratio']:g} x solo + {c['slack_ms']:g} ms")
    for cmp in c["comparisons"]:
        out.append(f"  {cmp['variant']:<6} {cmp['merchant']:<10} {fmt(cmp['p99_ms'], ' ms')} "
                   f"vs solo {fmt(cmp['solo_p99_ms'], ' ms')} (x{cmp['ratio']}), limit "
                   f"{fmt(cmp['limit_ms'], ' ms')}: {'ok' if cmp['ok'] else 'OVER'}")
    for p in c["problems"]:
        out.append(f"  problem: {p}")
    out.append("bound holds" if c["ok"] else "bound does NOT hold")
    return "\n".join(out)


def load_result(path: str) -> dict[str, Any]:
    with open(path, encoding="utf-8") as f:
        result = json.load(f)
    if result.get("schema") != SCHEMA or result.get("kind") != KIND:
        raise ValueError(f"{path} is not a bench/noisy.sh result (schema {SCHEMA})")
    result["check"] = check(result)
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
    except (OSError, ValueError, KeyError, TypeError) as e:
        print(f"noisy_summary: {e}", file=sys.stderr)
        return 2
    if args.output:
        with open(args.output, "w", encoding="utf-8") as f:
            json.dump(result, f, indent=2)
            f.write("\n")
    print(table(result))
    return 0 if result["check"]["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
