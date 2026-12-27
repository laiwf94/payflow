"""Tests for bench/summarize.py and bench/compare.py. Run with: python3 -m unittest discover -s bench"""

import contextlib
import io
import json
import os
import tempfile
import unittest

import compare
import summarize

ENV = {
    "label": "before",
    "started": "2026-12-01T00:00:00Z",
    "build": {"commit": "a" * 40, "dirty": False},
    "machine": {"cpu": "Test CPU", "cores": 4, "memory_gib": 16.0, "virtualization": "kvm", "os": "Linux"},
    "versions": {"java": "openjdk 25", "postgres": "17.10", "redpanda": "v25.2.9", "docker": "29", "k6": "v1.4.2"},
    "settings": {"rates": [100, 200], "duration": "30s", "runs": 5, "db_pool": 40, "pg_tmpfs": False,
                 "synchronous_commit": "on", "warmup": "30s", "warmup_rate": 100, "heap": "2g"},
    "idle_commits_per_s": 50.0,
}


def run(rate, rep, **over):
    r = {
        "rate": rate, "repetition": rep, "completed": rate * 30, "unfinished": 0, "api_errors": 0,
        "throughput": float(rate), "api_p50_ms": 5.0, "api_p99_ms": 40.0, "saga_p50_ms": 20.0,
        "saga_p99_ms": 150.0, "commits": rate * 30 * 12, "window_s": 52.0, "commits_per_order": 12.0,
    }
    r.update(over)
    return r


def result(env, runs):
    return summarize.summarize(env, runs)


class StatsTest(unittest.TestCase):
    def test_median_range_and_spread(self):
        s = summarize.stats([10, 12, 11, 30, 9])
        self.assertEqual(s, {"median": 11.0, "min": 9.0, "max": 30.0, "spread_pct": 190.9, "n": 5})

    def test_even_count_takes_the_middle_pair(self):
        self.assertEqual(summarize.stats([1, 2, 3, 4])["median"], 2.5)

    def test_missing_values_are_left_out(self):
        s = summarize.stats([None, 4, None])
        self.assertEqual((s["median"], s["n"], s["spread_pct"]), (4.0, 1, 0.0))
        self.assertIsNone(summarize.stats([None, None]))
        self.assertIsNone(summarize.stats([]))

    def test_zero_median_has_no_spread_instead_of_dividing_by_zero(self):
        self.assertEqual(summarize.stats([0, 0, 0])["spread_pct"], 0.0)


class SummarizeTest(unittest.TestCase):
    def test_groups_by_rate_and_sums_failures(self):
        runs = [run(200, 1, throughput=190.0), run(100, 1), run(200, 2, throughput=170.0, api_errors=3),
                run(100, 2, unfinished=7), run(200, 3, throughput=180.0)]
        res = result(ENV, runs)
        self.assertEqual(res["schema"], summarize.SCHEMA)
        self.assertEqual(list(res["summary"]), ["100", "200"])
        s200 = res["summary"]["200"]
        self.assertEqual(s200["runs"], 3)
        self.assertEqual(s200["api_errors"], 3)
        self.assertEqual(s200["throughput"]["median"], 180.0)
        self.assertEqual((s200["throughput"]["min"], s200["throughput"]["max"]), (170.0, 190.0))
        self.assertEqual(res["summary"]["100"]["unfinished"], 7)
        self.assertEqual(res["runs"], runs)

    def test_run_without_completed_orders_has_no_commits_per_order(self):
        res = result(ENV, [run(100, 1, commits_per_order=None, completed=0), run(100, 2, commits_per_order=11.0)])
        self.assertEqual(res["summary"]["100"]["commits_per_order"]["n"], 1)

    def test_table_names_the_machine_and_flags_failures(self):
        res = result(ENV, [run(100, 1, api_errors=2), run(100, 2, unfinished=1)])
        text = summarize.table(res)
        self.assertIn("Test CPU, 4 cores, 16.0 GiB, Linux, kvm", text)
        self.assertIn("idle 50.0 commits/s", text)
        line = next(l for l in text.splitlines() if l.startswith("100/s"))
        self.assertIn("12.0 ±0%", line)
        self.assertIn("2 API errors; 1 unfinished", line)

    def test_relay_mode_and_its_costs_are_shown(self):
        env = dict(ENV, settings=dict(ENV["settings"], relay_mode="wal", wal_level="logical"))
        res = result(env, [run(100, 1, outbox_updates_per_order=0.0, wal_kb_per_order=9.5),
                           run(100, 2, outbox_updates_per_order=0.0, wal_kb_per_order=10.5)])
        self.assertEqual(res["summary"]["100"]["wal_kb_per_order"]["median"], 10.0)
        text = summarize.table(res)
        self.assertIn("wal_level logical; relay wal", text)
        self.assertIn("outbox upd/order", text)
        line = next(l for l in text.splitlines() if l.startswith("100/s"))
        self.assertEqual(line.split()[-4:], ["0.00", "±0%", "10.0", "±10%"])

    def test_a_result_from_before_the_relay_costs_has_none_and_compares_without_a_verdict(self):
        old = result(ENV, [run(100, 1), run(100, 2)])
        self.assertIsNone(old["summary"]["100"]["wal_kb_per_order"])
        self.assertNotIn("relay", summarize.describe(ENV))
        new = result(ENV, [run(100, 1, outbox_updates_per_order=6.0, wal_kb_per_order=12.0)])
        rows = compare.compare(old, new)
        wal = next(r for r in rows if r["metric"] == "wal_kb_per_order")
        self.assertEqual((wal["verdict"], wal["change_pct"]), ("", None))

    def test_cli_writes_and_rereads_a_result(self):
        with tempfile.TemporaryDirectory() as d:
            env_path, runs_path, out = (os.path.join(d, n) for n in ("env.json", "runs.jsonl", "result.json"))
            with open(env_path, "w") as f:
                json.dump(ENV, f)
            with open(runs_path, "w") as f:
                f.write("\n".join(json.dumps(run(100, i)) for i in range(1, 4)) + "\n\n")
            with contextlib.redirect_stdout(io.StringIO()) as printed:
                self.assertEqual(summarize.main([env_path, runs_path, "--output", out]), 0)
            self.assertIn("100/s", printed.getvalue())
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(summarize.main([out]), 0)
            self.assertEqual(summarize.load_result(out)["summary"]["100"]["runs"], 3)

    def test_rejects_a_file_that_is_not_a_result(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "x.json")
            with open(path, "w") as f:
                json.dump({"metrics": {}}, f)
            with self.assertRaises(ValueError):
                summarize.load_result(path)
            with contextlib.redirect_stderr(io.StringIO()) as err:
                self.assertEqual(compare.main([path, path]), 2)
            self.assertIn("not a bench/run.sh result", err.getvalue())


class CompareTest(unittest.TestCase):
    def setUp(self):
        self.before = result(ENV, [run(100, i, throughput=t, commits_per_order=c, saga_p99_ms=p)
                                   for i, (t, c, p) in enumerate([(98, 12.1, 150), (100, 12.0, 160),
                                                                  (101, 11.9, 140)], 1)])
        after_env = dict(ENV, label="after", build={"commit": "b" * 40, "dirty": False})
        self.after = result(after_env, [run(100, i, throughput=t, commits_per_order=c, saga_p99_ms=p)
                                        for i, (t, c, p) in enumerate([(99, 8.1, 150), (100, 8.0, 170),
                                                                       (97, 7.9, 120)], 1)])

    def row(self, rows, metric):
        return next(r for r in rows if r["metric"] == metric)

    def test_fewer_commits_with_separate_ranges_is_better(self):
        r = self.row(compare.compare(self.before, self.after), "commits_per_order")
        self.assertEqual(r["verdict"], "better")
        self.assertAlmostEqual(r["change_pct"], -33.33, places=2)

    def test_overlapping_ranges_are_noise_whatever_the_median_does(self):
        rows = compare.compare(self.before, self.after)
        self.assertEqual(self.row(rows, "saga_p99_ms")["verdict"], "noise")
        self.assertEqual(self.row(rows, "throughput")["verdict"], "noise")

    def test_direction_follows_the_metric(self):
        lo = {"median": 1, "min": 1, "max": 1}
        hi = {"median": 2, "min": 2, "max": 2}
        self.assertEqual(compare.verdict(lo, hi, True), "better")
        self.assertEqual(compare.verdict(lo, hi, False), "worse")
        self.assertEqual(compare.verdict(hi, lo, True), "worse")
        self.assertEqual(compare.verdict(hi, lo, False), "better")
        self.assertEqual(compare.verdict(None, hi, True), "")
        self.assertIsNone(compare.change_pct({"median": 0}, hi))

    def test_only_shared_rates_are_compared_and_the_rest_are_named(self):
        extra = result(ENV, self.after["runs"] + [run(400, 1)])
        text = compare.render(self.before, extra)
        self.assertIn("Rates in only one result, not compared: 400/s", text)
        self.assertTrue(all(r["rate"] == 100 for r in compare.compare(self.before, extra)))

    def test_environment_differences_are_listed_but_not_the_expected_ones(self):
        moved = dict(ENV, label="x", started="later", idle_commits_per_s=70.0,
                     machine=dict(ENV["machine"], cores=8),
                     settings=dict(ENV["settings"], pg_tmpfs=True))
        diffs = {k for k, _, _ in compare.environment_diff(ENV, moved)}
        self.assertEqual(diffs, {"machine.cores", "settings.pg_tmpfs"})
        self.assertIn("machine.cores: 4 -> 8", compare.render(self.before, result(moved, self.after["runs"])))
        self.assertNotIn("Environments differ", compare.render(self.before, self.after))

    def test_markdown_table(self):
        text = compare.render(self.before, self.after, markdown=True)
        lines = text.splitlines()
        self.assertEqual(lines[0], "| rate | metric | before median [range] | after median [range] | change | verdict |")
        self.assertEqual(lines[1], "|---|---|---|---|---|---|")
        commits = next(l for l in lines if "commits/order" in l)
        self.assertEqual(commits, "| 100/s | commits/order | 12.0 [11.9-12.1] | 8.00 [7.90-8.10] | -33.3% | better |")

    def test_cli_on_files(self):
        with tempfile.TemporaryDirectory() as d:
            a, b = os.path.join(d, "a.json"), os.path.join(d, "b.json")
            for path, res in ((a, self.before), (b, self.after)):
                with open(path, "w") as f:
                    json.dump(res, f)
            with contextlib.redirect_stdout(io.StringIO()) as out:
                self.assertEqual(compare.main([a, b]), 0)
            self.assertIn("-33.3%  better", out.getvalue())
            with contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(compare.main([a, os.path.join(d, "missing.json")]), 2)


if __name__ == "__main__":
    unittest.main()
