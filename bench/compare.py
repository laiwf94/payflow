#!/usr/bin/env python3
"""Diffs two bench/run.sh results: per rate and metric, the change in the median and whether it is
bigger than the noise.

    bench/compare.py bench/results/baseline.json bench/results/runs/<stamp>/result.json
    bench/compare.py before.json after.json --markdown       # a table for a PR or the docs

A change counts only when the two builds' ranges (min to max over the repetitions) do not overlap:
with five runs each, overlapping ranges mean the difference is within what the machine does on its
own. Then it is "better" or "worse" by the metric's direction (more orders/s, fewer milliseconds,
fewer commits). Settings and machine details that differ between the two are listed first, since a
comparison across machines or settings measures those as well.

Exit status: 0 with the diff, 2 when a file cannot be read. Standard library only.
"""

from __future__ import annotations

import argparse
import sys
from typing import Any

from summarize import METRICS, fmt, load_result


def verdict(a: dict[str, Any] | None, b: dict[str, Any] | None, higher_is_better: bool) -> str:
    """'better', 'worse' or 'noise' (ranges overlap) for B against A; '' if either is missing."""
    if a is None or b is None:
        return ""
    if b["min"] > a["max"]:
        return "better" if higher_is_better else "worse"
    if b["max"] < a["min"]:
        return "worse" if higher_is_better else "better"
    return "noise"


def change_pct(a: dict[str, Any] | None, b: dict[str, Any] | None) -> float | None:
    if a is None or b is None or not a["median"]:
        return None
    return (b["median"] - a["median"]) / abs(a["median"]) * 100


def flatten(prefix: str, value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        out: dict[str, Any] = {}
        for k, v in value.items():
            out.update(flatten(f"{prefix}.{k}" if prefix else k, v))
        return out
    return {prefix: value}


# Differences that are expected between any two runs and say nothing about comparability.
IGNORED = {"label", "started", "build.commit", "idle_commits_per_s"}


def environment_diff(a: dict[str, Any], b: dict[str, Any]) -> list[tuple[str, Any, Any]]:
    fa, fb = flatten("", a), flatten("", b)
    return [
        (k, fa.get(k), fb.get(k))
        for k in sorted(set(fa) | set(fb))
        if k not in IGNORED and fa.get(k) != fb.get(k)
    ]


def compare(a: dict[str, Any], b: dict[str, Any]) -> list[dict[str, Any]]:
    """One row per rate both results ran and metric: the two stats, the change and the verdict."""
    rows = []
    shared = sorted(set(a["summary"]) & set(b["summary"]), key=int)
    for rate in shared:
        for key, heading, unit, higher in METRICS:
            sa, sb = a["summary"][rate].get(key), b["summary"][rate].get(key)
            rows.append(
                {
                    "rate": int(rate),
                    "metric": key,
                    "heading": heading,
                    "unit": unit,
                    "a": sa,
                    "b": sb,
                    "change_pct": change_pct(sa, sb),
                    "verdict": verdict(sa, sb, higher),
                }
            )
    return rows


def side(s: dict[str, Any] | None, unit: str) -> str:
    if s is None:
        return "-"
    return f"{fmt(s['median'], unit)} [{fmt(s['min'])}-{fmt(s['max'])}]"


def render(a: dict[str, Any], b: dict[str, Any], markdown: bool = False) -> str:
    ea, eb = a.get("environment", {}), b.get("environment", {})
    la, lb = ea.get("label", "A"), eb.get("label", "B")
    out = []
    diffs = environment_diff(ea, eb)
    if diffs:
        out.append("Environments differ:")
        out.extend(f"  {k}: {va!r} -> {vb!r}" for k, va, vb in diffs)
        out.append("")
    only = sorted(set(a["summary"]) ^ set(b["summary"]), key=int)
    if only:
        out.append("Rates in only one result, not compared: " + ", ".join(f"{r}/s" for r in only))
        out.append("")
    headings = ["rate", "metric", f"{la} median [range]", f"{lb} median [range]", "change", "verdict"]
    body = []
    for row in compare(a, b):
        pct = row["change_pct"]
        body.append(
            [
                f"{row['rate']}/s",
                row["heading"],
                side(row["a"], row["unit"]),
                side(row["b"], row["unit"]),
                "-" if pct is None else f"{pct:+.1f}%",
                row["verdict"],
            ]
        )
    if markdown:
        out.append("| " + " | ".join(headings) + " |")
        out.append("|" + "|".join("---" for _ in headings) + "|")
        out.extend("| " + " | ".join(r) + " |" for r in body)
    else:
        widths = [max(len(h), *(len(r[i]) for r in body)) if body else len(h) for i, h in enumerate(headings)]
        out.append("  ".join(h.ljust(w) for h, w in zip(headings, widths)).rstrip())
        out.extend("  ".join(c.ljust(w) for c, w in zip(r, widths)).rstrip() for r in body)
    return "\n".join(out)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("before", help="result.json of the build to compare against")
    parser.add_argument("after", help="result.json of the build being judged")
    parser.add_argument("--markdown", action="store_true", help="print a Markdown table")
    args = parser.parse_args(argv)
    try:
        a, b = load_result(args.before), load_result(args.after)
    except (OSError, ValueError) as e:
        print(f"compare: {e}", file=sys.stderr)
        return 2
    print(render(a, b, markdown=args.markdown))
    return 0


if __name__ == "__main__":
    sys.exit(main())
