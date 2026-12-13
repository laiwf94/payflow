"""Tests for bench/noisy_summary.py. Run with: python3 -m unittest discover -s bench"""

import contextlib
import copy
import io
import json
import os
import tempfile
import unittest

import noisy_summary

ENV = {
    "label": "week7",
    "started": "2026-12-13T00:00:00Z",
    "build": {"commit": "c" * 40, "dirty": False},
    "machine": {"cpu": "Test CPU", "cores": 4, "memory_gib": 16.0},
    "settings": {"quiet": {"globex": 20, "initech": 20}, "noisy": {"acme": 1000},
                 "variants": ["solo", "noisy", "slow"], "duration": "30s", "runs": 3, "slow_ms": 2000},
    "bound": {"max_ratio": 2, "slack_ms": 100},
}


def merchant(p99, created=600, completed=None, **over):
    m = {"rate": 20, "created": created, "rate_limited": 0, "failed": 0,
         "completed": created if completed is None else completed, "not_completed": 0,
         "saga_p50_ms": p99 / 2, "saga_p99_ms": p99, "saga_max_ms": p99 * 1.5}
    m.update(over)
    return m


def run(variant, rep, quiet_p99=50.0, noisy=True, **over):
    merchants = {"globex": merchant(quiet_p99), "initech": merchant(quiet_p99 + 5)}
    if noisy and variant != "solo":
        merchants["acme"] = merchant(9000.0, created=7000, rate=1000, rate_limited=23000)
    r = {"variant": variant, "repetition": rep, "unfinished": 0, "states": {}, "merchants": merchants}
    r.update(over)
    return r


def runs(solo=(50, 60, 55), noisy=(150, 170, 160), slow=(120, 130, 125)):
    out = []
    for i in range(3):
        out += [run("solo", i + 1, solo[i]), run("noisy", i + 1, noisy[i]), run("slow", i + 1, slow[i])]
    return out


class SummarizeTest(unittest.TestCase):
    def test_medians_per_variant_and_merchant(self):
        res = noisy_summary.summarize(ENV, runs())
        self.assertEqual((res["schema"], res["kind"]), (noisy_summary.SCHEMA, "noisy"))
        self.assertEqual(list(res["summary"]), ["solo", "noisy", "slow"])
        solo = res["summary"]["solo"]
        self.assertEqual(sorted(solo["merchants"]), ["globex", "initech"])
        g = solo["merchants"]["globex"]
        self.assertEqual((g["runs"], g["created"], g["completed"]), (3, 1800, 1800))
        self.assertEqual(g["saga_p99_ms"]["median"], 55.0)
        self.assertEqual((g["saga_p99_ms"]["min"], g["saga_p99_ms"]["max"]), (50.0, 60.0))
        acme = res["summary"]["noisy"]["merchants"]["acme"]
        self.assertEqual((acme["created"], acme["rate_limited"]), (21000, 69000))

    def test_bound_holds_within_twice_solo_plus_slack(self):
        # globex solo median 55: limit 210; noisy median 160 and slow 125 are under it.
        res = noisy_summary.summarize(ENV, runs())
        c = res["check"]
        self.assertTrue(c["ok"], c["problems"])
        noisy_globex = next(x for x in c["comparisons"] if x["variant"] == "noisy" and x["merchant"] == "globex")
        self.assertEqual((noisy_globex["solo_p99_ms"], noisy_globex["p99_ms"], noisy_globex["limit_ms"]),
                         (55.0, 160.0, 210.0))
        self.assertEqual(noisy_globex["ratio"], 2.91)
        self.assertEqual(len(c["comparisons"]), 4)

    def test_bound_fails_on_the_median_not_one_slow_run(self):
        ok = noisy_summary.summarize(ENV, runs(noisy=(150, 4000, 160)))
        self.assertTrue(ok["check"]["ok"])
        over = noisy_summary.summarize(ENV, runs(noisy=(400, 4000, 160)))
        self.assertFalse(over["check"]["ok"])
        self.assertIn("noisy: globex saga p99 400.0 ms is over 210.0 ms", over["check"]["problems"][0])

    def test_ratio_and_slack_come_from_the_environment(self):
        env = copy.deepcopy(ENV)
        env["bound"] = {"max_ratio": 1, "slack_ms": 0}
        c = noisy_summary.summarize(env, runs())["check"]
        self.assertFalse(c["ok"])
        self.assertEqual(c["max_ratio"], 1.0)
        self.assertTrue(all(not x["ok"] for x in c["comparisons"]))

    def test_quiet_orders_must_all_complete_in_every_run(self):
        rs = runs()
        rs[4]["merchants"]["initech"].update(completed=598, not_completed=2)
        problems = noisy_summary.summarize(ENV, rs)["check"]["problems"]
        self.assertEqual(problems, ["noisy run 2: initech had 2 orders that did not complete",
                                    "noisy run 2: initech created 600 orders, 598 completed"])

    def test_noisy_merchant_may_wait_but_not_fail(self):
        rs = runs()
        rs[1]["merchants"]["acme"].update(completed=6990, not_completed=10)
        self.assertTrue(noisy_summary.summarize(ENV, rs)["check"]["ok"])
        rs[1]["merchants"]["acme"]["failed"] = 3
        self.assertEqual(noisy_summary.summarize(ENV, rs)["check"]["problems"],
                         ["noisy run 1: acme had 3 failed requests"])

    def test_unfinished_and_missing_merchants_are_problems(self):
        rs = runs()
        rs[2]["unfinished"] = 5
        rs[3] = run("solo", 2, 60, merchants={"globex": merchant(60)})
        rs[7] = run("noisy", 3, 160, noisy=False)
        problems = noisy_summary.summarize(ENV, rs)["check"]["problems"]
        self.assertIn("slow run 1: 5 orders still in the saga", problems)
        self.assertIn("solo run 2: no orders from initech", problems)
        self.assertIn("noisy run 3: no orders from acme", problems)

    def test_without_solo_runs_nothing_is_compared(self):
        rs = [r for r in runs() if r["variant"] != "solo"]
        c = noisy_summary.summarize(ENV, rs)["check"]
        self.assertEqual((c["ok"], c["comparisons"]), (False, []))
        self.assertIn("no solo runs to compare with", c["problems"])

    def test_table_shows_every_merchant_and_the_verdict(self):
        text = noisy_summary.table(noisy_summary.summarize(ENV, runs(noisy=(400, 500, 450))))
        self.assertIn("Test CPU, 4 cores, 16.0 GiB", text)
        self.assertIn("bound: quiet saga p99 <= 2 x solo + 100 ms", text)
        line = next(l for l in text.splitlines() if l.startswith("noisy") and "acme" in l)
        self.assertIn("69,000", line)
        self.assertIn("noisy  globex     450 ms vs solo 55.0 ms (x8.18), limit 210 ms: OVER", text)
        self.assertTrue(text.endswith("bound does NOT hold"))


class CliTest(unittest.TestCase):
    def write(self, d, rs):
        env_path, runs_path = os.path.join(d, "env.json"), os.path.join(d, "runs.jsonl")
        with open(env_path, "w") as f:
            json.dump(ENV, f)
        with open(runs_path, "w") as f:
            f.write("\n".join(json.dumps(r) for r in rs) + "\n")
        return env_path, runs_path

    def test_writes_and_rereads_a_result_and_exits_by_the_bound(self):
        with tempfile.TemporaryDirectory() as d:
            env_path, runs_path = self.write(d, runs())
            out = os.path.join(d, "result.json")
            with contextlib.redirect_stdout(io.StringIO()) as printed:
                self.assertEqual(noisy_summary.main([env_path, runs_path, "--output", out]), 0)
            self.assertIn("bound holds", printed.getvalue())
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(noisy_summary.main([out]), 0)

            env_path, runs_path = self.write(d, runs(noisy=(900, 900, 900)))
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(noisy_summary.main([env_path, runs_path, "--output", out]), 1)
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(noisy_summary.main([out]), 1)

    def test_a_saved_result_is_checked_again_not_trusted(self):
        with tempfile.TemporaryDirectory() as d:
            out = os.path.join(d, "result.json")
            res = noisy_summary.summarize(ENV, runs(noisy=(900, 900, 900)))
            res["check"] = {"ok": True, "problems": [], "comparisons": []}
            with open(out, "w") as f:
                json.dump(res, f)
            self.assertFalse(noisy_summary.load_result(out)["check"]["ok"])

    def test_rejects_a_bench_run_result_and_missing_files(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "x.json")
            with open(path, "w") as f:
                json.dump({"schema": 1, "summary": {}}, f)
            with contextlib.redirect_stderr(io.StringIO()) as err:
                self.assertEqual(noisy_summary.main([path]), 2)
            self.assertIn("not a bench/noisy.sh result", err.getvalue())
            with contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(noisy_summary.main([os.path.join(d, "none.json")]), 2)


if __name__ == "__main__":
    unittest.main()
