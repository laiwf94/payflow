"""Unit tests for event_contract.py; CI runs them with python3 -m unittest discover -s scripts."""

import copy
import io
import json
import os
import subprocess
import tempfile
import unittest
from contextlib import redirect_stdout

import event_contract as ec

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
REAL = ec.load_dir(os.path.join(ROOT, ec.SCHEMAS))

ENVELOPE = {
    "type": "object",
    "properties": {
        "event_id": {"type": "string", "pattern": "^[0-9a-f-]{36}$"},
        "event_type": {"type": "string"},
        "event_version": {"type": "integer", "minimum": 1},
        "occurred_at": {"type": "string"},
    },
    "required": ["event_id", "event_type", "event_version", "occurred_at"],
}


def thing(**props):
    """v1/thing.happened.json: the envelope plus `props`."""
    p = {"event_type": {"const": "thing.happened"}, "event_version": {"const": 1}}
    p.update(props)
    return {"allOf": [{"$ref": "envelope.json"}], "properties": p}


def docs(event, **more):
    out = {"v1/envelope.json": ENVELOPE, "v1/thing.happened.json": event}
    out.update(more)
    return out


BASE = thing(
    colour={"type": "string", "enum": ["red", "green"]},
    count={"type": "integer", "minimum": 1, "maximum": 10},
    tags={"type": "array", "items": {"type": "string", "pattern": "^[a-z]+$"}, "maxItems": 3},
    note={"type": "string"},
)
BASE["required"] = ["colour", "count"]


def changed(edit):
    new = copy.deepcopy(BASE)
    edit(new)
    return ec.check(docs(BASE), docs(new))


class RealSchemasTest(unittest.TestCase):
    def test_every_type_is_found_where_it_belongs(self):
        types = ec.contracts(REAL)
        self.assertEqual(len(types), 22)
        self.assertIn(("order.completed", 1), types)
        self.assertIn(("ops.action_taken", 1), types)
        self.assertIn(("webhook_endpoint.disabled", 1), types)

    def test_they_are_compatible_with_themselves(self):
        self.assertEqual(ec.check(REAL, REAL), [])

    def test_the_envelope_reaches_every_type(self):
        for (etype, _), flat in ec.contracts(REAL).items():
            self.assertTrue(
                {"event_id", "event_type", "event_version", "occurred_at"}
                <= set(flat["required"]),
                etype,
            )

    def test_a_new_order_state_would_break_previous_state(self):
        new = copy.deepcopy(REAL)
        prev = new["v1/order-event.json"]["$defs"]["event"]["properties"]["previous_state"]
        prev["enum"] = prev["enum"] + ["ON_HOLD"]
        problems = ec.check(REAL, new)
        # Types that narrow previous_state themselves are untouched; the others aren't.
        self.assertIn("order.redacted v1.previous_state: allows new values ['ON_HOLD']", problems)
        self.assertFalse([p for p in problems if p.startswith("order.completed ")])


class RulesTest(unittest.TestCase):
    def test_unchanged_is_compatible(self):
        self.assertEqual(changed(lambda s: None), [])

    def test_a_new_optional_or_required_property_is_compatible(self):
        def edit(s):
            s["properties"]["size"] = {"type": "integer"}
            s["required"] = s["required"] + ["size"]

        self.assertEqual(changed(edit), [])

    def test_narrowing_is_compatible(self):
        def edit(s):
            p = s["properties"]
            p["colour"]["enum"] = ["red"]
            p["count"]["minimum"] = 2
            p["count"]["maximum"] = 5
            p["tags"]["maxItems"] = 2
            p["note"]["pattern"] = "^n"
            s["required"] = s["required"] + ["note"]

        self.assertEqual(changed(edit), [])

    def test_a_const_inside_the_old_bounds_is_compatible(self):
        def edit(s):
            s["properties"]["count"] = {"type": "integer", "const": 3}
            s["properties"]["colour"] = {"type": "string", "const": "green"}

        self.assertEqual(changed(edit), [])

    def test_a_const_outside_the_old_bounds_is_not(self):
        def edit(s):
            s["properties"]["count"] = {"type": "integer", "const": 11}

        self.assertEqual(
            changed(edit), ["thing.happened v1.count: maximum 10 relaxed to none"]
        )

    def test_a_new_enum_value(self):
        self.assertEqual(
            changed(lambda s: s["properties"]["colour"].update(enum=["red", "green", "blue"])),
            ["thing.happened v1.colour: allows new values ['blue']"],
        )

    def test_dropping_an_enum(self):
        self.assertEqual(
            changed(lambda s: s["properties"]["colour"].pop("enum")),
            ["thing.happened v1.colour: allowed only ['red', 'green'], now allows any value"],
        )

    def test_a_changed_type(self):
        self.assertEqual(
            changed(lambda s: s["properties"]["count"].update(type="string")),
            ["thing.happened v1.count: type integer became string"],
        )

    def test_relaxed_bounds(self):
        def edit(s):
            s["properties"]["count"]["minimum"] = 0
            del s["properties"]["count"]["maximum"]
            s["properties"]["tags"]["maxItems"] = 4

        self.assertEqual(
            changed(edit),
            [
                "thing.happened v1.count: minimum 1 relaxed to 0",
                "thing.happened v1.count: maximum 10 relaxed to none",
                "thing.happened v1.tags: maxItems 3 relaxed to 4",
            ],
        )

    def test_a_changed_pattern_in_items(self):
        self.assertEqual(
            changed(lambda s: s["properties"]["tags"]["items"].update(pattern="^[a-z0-9]+$")),
            ["thing.happened v1.tags[]: pattern ^[a-z]+$ was dropped or changed"],
        )

    def test_no_longer_required_or_declared(self):
        def edit(s):
            s["required"] = ["count"]
            del s["properties"]["note"]

        self.assertEqual(
            changed(edit),
            [
                "thing.happened v1: colour is no longer required",
                "thing.happened v1.note: no longer declared",
            ],
        )

    def test_a_shared_definition_changes_every_type_that_uses_it(self):
        envelope = copy.deepcopy(ENVELOPE)
        envelope["required"] = ["event_id", "event_type", "event_version"]
        new = docs(BASE)
        new["v1/envelope.json"] = envelope
        self.assertEqual(
            ec.check(docs(BASE), new), ["thing.happened v1: occurred_at is no longer required"]
        )

    def test_removing_a_type_or_version(self):
        self.assertEqual(
            ec.check(docs(BASE), {"v1/envelope.json": ENVELOPE}), ["thing.happened v1: removed"]
        )

    def test_a_breaking_change_goes_into_a_new_version(self):
        v2 = copy.deepcopy(BASE)
        v2["allOf"] = [{"$ref": "../v1/envelope.json"}]
        v2["properties"]["event_version"] = {"const": 2}
        v2["properties"]["count"] = {"type": "string"}
        self.assertEqual(
            ec.check(docs(BASE), docs(BASE, **{"v2/thing.happened.json": v2})), []
        )
        self.assertEqual(ec.contracts(docs(BASE, **{"v2/thing.happened.json": v2}))[
            ("thing.happened", 2)
        ]["properties"]["count"], {"type": "string"})


class ReadingTest(unittest.TestCase):
    def test_allof_branches_combine(self):
        a = {"type": "string", "enum": ["a", "b", "c"], "pattern": "^x"}
        b = {"enum": ["b", "c", "d"], "pattern": "^y", "minLength": 2}
        merged = ec.merge(ec.flatten({}, "f", a), ec.flatten({}, "f", b), "f")
        self.assertEqual(
            merged, {"type": "string", "enum": ["b", "c"], "pattern": ["^x", "^y"], "minLength": 2}
        )

    def test_contradicting_branches(self):
        with self.assertRaisesRegex(ec.SchemaError, "disagree on type"):
            ec.flatten({}, "f", {"allOf": [{"type": "string"}, {"type": "integer"}]})
        with self.assertRaisesRegex(ec.SchemaError, "is not one of its enum"):
            ec.flatten({}, "f", {"allOf": [{"enum": ["a"]}, {"const": "b"}]})

    def test_an_unknown_keyword_fails(self):
        with self.assertRaisesRegex(ec.SchemaError, "unsupported keywords \\['format'\\]"):
            ec.contracts(docs(thing(at={"type": "string", "format": "date-time"})))

    def test_a_bad_ref_fails(self):
        with self.assertRaisesRegex(ec.SchemaError, "names no schema"):
            ec.contracts({"v1/thing.happened.json": BASE})
        with self.assertRaisesRegex(ec.SchemaError, "doesn't resolve"):
            ec.contracts(docs({"allOf": [{"$ref": "envelope.json#/$defs/nope"}]}))

    def test_a_circular_ref_fails(self):
        with self.assertRaisesRegex(ec.SchemaError, "circular"):
            ec.contracts({"v1/a.json": {"$ref": "a.json"}})

    def test_a_type_in_the_wrong_file_fails(self):
        with self.assertRaisesRegex(ec.SchemaError, "belongs in v1/thing.happened.json"):
            ec.contracts({"v1/envelope.json": ENVELOPE, "v1/other.json": BASE})
        with self.assertRaisesRegex(ec.SchemaError, "belongs in v1/thing.happened.json"):
            ec.contracts({"v2/envelope.json": ENVELOPE, "v2/thing.happened.json": BASE})

    def test_an_event_schema_needs_a_version(self):
        s = copy.deepcopy(BASE)
        del s["properties"]["event_version"]
        with self.assertRaisesRegex(ec.SchemaError, "fixes event_version"):
            ec.contracts(docs(s))


class GitTest(unittest.TestCase):
    """main() on a throwaway repository: a release, later commits, and a breaking one."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.repo = self.tmp.name
        self.git("init", "-q", "-b", "main")
        self.git("config", "user.name", "test")
        self.git("config", "user.email", "test@example.invalid")
        self.git("config", "commit.gpgsign", "false")
        self.git("config", "tag.gpgsign", "false")

    def tearDown(self):
        self.tmp.cleanup()

    def git(self, *args):
        return subprocess.run(
            ["git", "-C", self.repo, *args], check=True, capture_output=True, text=True
        ).stdout

    def commit(self, files, message):
        root = os.path.join(self.repo, ec.SCHEMAS)
        for name, content in files.items():
            path = os.path.join(root, name)
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "w", encoding="utf-8") as f:
                json.dump(content, f)
        with open(os.path.join(self.repo, "README"), "a", encoding="utf-8") as f:
            f.write(message + "\n")
        self.git("add", "-A")
        self.git("commit", "-q", "-m", message)

    def run_main(self, *args):
        out = io.StringIO()
        with redirect_stdout(out):
            code = ec.main(["--repo", self.repo, *args])
        return code, out.getvalue()

    def test_first_schemas_have_nothing_to_compare_with(self):
        self.commit({}, "start")
        self.commit(docs(BASE), "schemas")
        code, out = self.run_main()
        self.assertEqual(code, 0)
        self.assertIn("no earlier schemas", out)

    def test_compares_with_the_last_release_and_the_parent(self):
        self.commit(docs(BASE), "schemas")
        self.git("tag", "v0.1.0")
        self.git("tag", "v0.2.0-rc.1")  # a prerelease is not a release
        wider = copy.deepcopy(BASE)
        wider["properties"]["size"] = {"type": "integer"}
        self.commit({"v1/thing.happened.json": wider}, "add size")
        self.commit({}, "unrelated")
        code, out = self.run_main()
        self.assertEqual(code, 0, out)
        self.assertIn("compatible with release v0.1.0", out)
        self.assertIn("compatible with parent commit", out)

    def test_fails_a_change_the_release_did_not_allow(self):
        self.commit(docs(BASE), "schemas")
        self.git("tag", "v0.1.0")
        broken = copy.deepcopy(BASE)
        broken["properties"]["colour"]["enum"] = ["red", "green", "blue"]
        self.commit({"v1/thing.happened.json": broken}, "blue")
        code, out = self.run_main()
        self.assertEqual(code, 1)
        self.assertIn("incompatible with release v0.1.0", out)
        self.assertIn("incompatible with parent commit", out)
        self.assertIn("colour: allows new values ['blue']", out)
        # The next commit is compatible with its parent but still not with the release.
        self.commit({}, "later")
        code, out = self.run_main()
        self.assertEqual(code, 1)
        self.assertIn("incompatible with release v0.1.0", out)
        self.assertIn("compatible with parent commit", out)

    def test_against_names_the_baseline(self):
        self.commit(docs(BASE), "schemas")
        first = self.git("rev-parse", "HEAD").strip()
        self.commit({}, "later")
        code, out = self.run_main("--against", first)
        self.assertEqual(code, 0)
        self.assertIn(f"compatible with ref {first}", out)

    def test_a_single_commit_says_to_fetch_history(self):
        self.commit(docs(BASE), "schemas")
        with self.assertRaisesRegex(SystemExit, "fetch the whole history"):
            self.run_main()


if __name__ == "__main__":
    unittest.main()
