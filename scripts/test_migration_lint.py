"""Unit tests for migration_lint.py; CI runs them with python3 -m unittest discover -s scripts."""

import hashlib
import io
import os
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from unittest import mock

import migration_lint as ml

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
REAL = os.path.join(ROOT, ml.MIGRATIONS)


def whats(sql):
    findings, stale = ml.lint_sql("V1__t.sql", sql)
    return [f.what for f in findings], [s.what for s in stale]


class Destructive(unittest.TestCase):
    def assertFlags(self, sql, what):
        found, _ = whats(sql)
        self.assertEqual([what], found, sql)

    def assertClean(self, sql):
        self.assertEqual(([], []), whats(sql), sql)

    def test_drops_of_objects(self):
        self.assertFlags("DROP TABLE orders;", "drops a table")
        self.assertFlags("drop table if exists orders cascade;", "drops a table")
        self.assertFlags("DROP VIEW v;", "drops a view")
        self.assertFlags("DROP MATERIALIZED VIEW v;", "drops a materialized view")
        self.assertFlags("DROP SEQUENCE s;", "drops a sequence")
        self.assertFlags("DROP TYPE order_state;", "drops a type")
        self.assertFlags("DROP SCHEMA archive;", "drops a schema")

    def test_drops_that_only_relax_or_rebuild(self):
        self.assertClean("DROP INDEX orders_due;")
        self.assertClean("DROP TRIGGER t ON orders;")
        self.assertClean("DROP FUNCTION f();")
        self.assertClean("ALTER TABLE orders DROP CONSTRAINT orders_known_state;")
        self.assertClean("ALTER TABLE orders ALTER COLUMN note DROP NOT NULL;")
        self.assertClean("ALTER TABLE orders ALTER COLUMN note DROP DEFAULT;")

    def test_column_drops_in_any_action(self):
        self.assertFlags("ALTER TABLE orders DROP COLUMN note;", "drops a column")
        self.assertFlags("ALTER TABLE orders DROP note;", "drops a column")
        self.assertFlags("ALTER TABLE IF EXISTS ONLY public.orders DROP COLUMN IF EXISTS note;", "drops a column")
        self.assertFlags(
            "ALTER TABLE orders\n    ADD COLUMN a text,\n    DROP CONSTRAINT c,\n    DROP COLUMN b;",
            "drops a column",
        )

    def test_renames(self):
        self.assertFlags("ALTER TABLE orders RENAME TO purchases;", "renames a table or column")
        self.assertFlags("ALTER TABLE orders RENAME COLUMN note TO memo;", "renames a table or column")
        self.assertFlags("ALTER TABLE orders RENAME note TO memo;", "renames a table or column")
        self.assertFlags("ALTER TYPE order_state RENAME VALUE 'A' TO 'B';", "renames a type")
        self.assertFlags("ALTER VIEW v RENAME TO w;", "renames a view")
        self.assertFlags("ALTER TABLE orders SET SCHEMA archive;", "moves a table to another schema")
        self.assertClean("ALTER TABLE orders RENAME CONSTRAINT a TO b;")
        self.assertClean("ALTER INDEX orders_due RENAME TO orders_due_old;")

    def test_type_and_nullability(self):
        self.assertFlags("ALTER TABLE orders ALTER COLUMN amount TYPE numeric;", "changes a column's type")
        self.assertFlags("ALTER TABLE orders ALTER amount SET DATA TYPE numeric;", "changes a column's type")
        self.assertFlags("ALTER TABLE orders ALTER COLUMN note SET NOT NULL;", "makes a column NOT NULL")
        self.assertClean("ALTER TABLE orders ALTER COLUMN xid SET DEFAULT pg_current_xact_id();")

    def test_added_columns(self):
        self.assertFlags("ALTER TABLE orders ADD COLUMN n integer NOT NULL;", "adds a NOT NULL column without a DEFAULT")
        self.assertFlags("ALTER TABLE orders ADD n integer NOT NULL;", "adds a NOT NULL column without a DEFAULT")
        self.assertClean("ALTER TABLE orders ADD COLUMN n integer NOT NULL DEFAULT 0;")
        self.assertClean("ALTER TABLE orders ADD COLUMN n bigint NOT NULL GENERATED ALWAYS AS IDENTITY;")
        self.assertClean("ALTER TABLE orders ADD COLUMN n integer;")
        self.assertClean("ALTER TABLE orders ADD CONSTRAINT c CHECK (n IS NOT NULL) NOT VALID;")
        self.assertClean("ALTER TABLE orders ADD CHECK (n IS NOT NULL);")
        # A new table's NOT NULL columns are no one's problem yet.
        self.assertClean("CREATE TABLE t (id uuid NOT NULL, n integer NOT NULL);")

    def test_data_loss(self):
        self.assertFlags("TRUNCATE orders;", "truncates a table")
        self.assertFlags("DELETE FROM orders WHERE state = 'X';", "deletes rows")
        self.assertClean("UPDATE orders SET note = '' WHERE note IS NULL;")
        self.assertClean("CREATE TRIGGER t AFTER INSERT OR UPDATE OR DELETE ON orders FOR EACH ROW EXECUTE FUNCTION f();")
        self.assertClean("CREATE TABLE t (o uuid REFERENCES orders (id) ON DELETE CASCADE);")

    def test_text_in_comments_and_strings_is_not_sql(self):
        self.assertClean("-- DROP TABLE orders;\nSELECT 1;")
        self.assertClean("/* DROP TABLE orders; /* nested */ still a comment */ SELECT 1;")
        self.assertClean("COMMENT ON TABLE orders IS 'DROP TABLE orders; truncate it';")
        self.assertClean("SELECT E'it\\'s; DELETE FROM orders';")
        self.assertClean("SELECT 'it''s; DROP TABLE orders';")
        self.assertFlags('ALTER TABLE "Odd; name" DROP COLUMN x;', "drops a column")

    def test_function_bodies_are_stored_not_run(self):
        self.assertClean(
            "CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$\n"
            "BEGIN DELETE FROM orders WHERE false; DROP TABLE x; RETURN NULL; END\n$$;"
        )
        self.assertClean("CREATE FUNCTION f() RETURNS int LANGUAGE sql AS $fn$ TRUNCATE t; SELECT 1 $fn$;")

    def test_do_blocks_run_now(self):
        findings, _ = ml.lint_sql(
            "V1__t.sql",
            "SELECT 1;\nDO $$\nBEGIN\n    IF true THEN\n        NULL;\n    ELSE\n        DROP TABLE legacy;\n"
            "    END IF;\nEND\n$$;\n",
        )
        # The line is where the statement starts in the body, here the ELSE before the DROP.
        self.assertEqual([("drops a table", 6)], [(f.what, f.line) for f in findings])

    def test_lines_count_comments_strings_and_bodies(self):
        sql = (
            "-- header\n/* two\nlines */\nCREATE FUNCTION f() RETURNS int AS $$\nSELECT 1\n$$ LANGUAGE sql;\n"
            "SELECT 'a\nb';\n\nALTER TABLE t\n  DROP COLUMN c;\n"
        )
        findings, _ = ml.lint_sql("V1__t.sql", sql)
        self.assertEqual([10], [f.line for f in findings])


class Markers(unittest.TestCase):
    def test_marker_right_above_lets_one_statement_through(self):
        sql = (
            "-- contract: 0.3.0 stopped reading note.\nALTER TABLE orders DROP COLUMN note;\n"
            "ALTER TABLE orders DROP COLUMN memo;\n"
        )
        findings, stale = ml.lint_sql("V1__t.sql", sql)
        self.assertEqual([3], [f.line for f in findings])
        self.assertEqual([], stale)

    def test_marker_in_a_block_comment_and_among_other_comments(self):
        self.assertEqual(
            ([], []),
            whats("-- Why:\n/* Contract: nothing reads it since 0.3.0 */\n-- more\nDROP TABLE t;"),
        )

    def test_marker_needs_a_reason(self):
        found, _ = whats("-- contract:\nDROP TABLE t;")
        self.assertEqual(["drops a table"], found)

    def test_marker_after_the_statement_starts_does_not_count(self):
        found, _ = whats("DROP TABLE -- contract: too late\n t;")
        self.assertEqual(["drops a table"], found)

    def test_marker_above_a_harmless_statement_fails(self):
        _, stale = whats("-- contract: nothing\nCREATE INDEX i ON t (a);")
        self.assertEqual(["contract marker above a statement that removes nothing"], stale)

    def test_marker_above_a_do_block_covers_its_body(self):
        self.assertEqual(([], []), whats("-- contract: empty since 0.3.0\nDO $$ BEGIN DELETE FROM t; END $$;"))


class Directory(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = self.tmp.name

    def tearDown(self):
        self.tmp.cleanup()

    def write(self, name, sql):
        path = os.path.join(self.dir, name)
        with open(path, "w", encoding="utf-8") as f:
            f.write(sql)
        return hashlib.sha256(sql.encode()).hexdigest()

    def test_the_real_migrations_pass(self):
        self.assertEqual([], ml.lint_dir(REAL))

    def test_every_shipped_entry_still_needs_its_place(self):
        # Each grandfathered migration really is destructive, so the list can't grow stale.
        for version in ml.SHIPPED:
            self.assertLessEqual(version, ml.SHIPPED_THROUGH)
            [name] = [n for n in os.listdir(REAL) if n.startswith(f"V{version}__")]
            with open(os.path.join(REAL, name), encoding="utf-8") as f:
                findings, _ = ml.lint_sql(name, f.read())
            self.assertTrue(findings, name)

    def test_a_new_destructive_migration_fails_the_real_directory(self):
        for name in os.listdir(REAL):
            with open(os.path.join(REAL, name), "rb") as src, open(os.path.join(self.dir, name), "wb") as dst:
                dst.write(src.read())
        self.write("V900__drop_note.sql", "ALTER TABLE orders DROP COLUMN note;\n")
        self.assertEqual(
            ["V900__drop_note.sql:1: drops a column: ALTER TABLE ORDERS DROP COLUMN NOTE"], ml.lint_dir(self.dir)
        )

    def test_shipped_entries_are_pinned_and_closed(self):
        digest = self.write("V2__old.sql", "DROP TABLE a;\n")
        self.write("V7__new.sql", "DROP TABLE b;\n")
        self.write("V3__fine.sql", "CREATE TABLE c (id int);\n")
        shipped = {2: (digest, "why"), 3: ("x", "why"), 7: (hashlib.sha256(b"DROP TABLE b;\n").hexdigest(), "why"), 9: ("", "")}
        problems = ml.lint_dir(self.dir, shipped=shipped, shipped_through=5)
        self.assertIn("V3__fine.sql: changed since it shipped", problems[0])
        self.assertIn("V7__new.sql: SHIPPED lists V7, but only migrations up to V5 may be listed", problems[1])
        self.assertEqual("V9: listed in SHIPPED but no such migration", problems[2])
        self.assertEqual(3, len(problems))

    def test_a_shipped_entry_that_removes_nothing_fails(self):
        digest = self.write("V2__old.sql", "CREATE TABLE a (id int);\n")
        self.assertEqual(
            ["V2__old.sql: listed in SHIPPED but has no destructive statement"],
            ml.lint_dir(self.dir, shipped={2: (digest, "why")}, shipped_through=5),
        )

    def test_a_shipped_file_that_changed_fails(self):
        self.write("V2__old.sql", "DROP TABLE a;\n-- and a comment\n")
        digest = hashlib.sha256(b"DROP TABLE a;\n").hexdigest()
        [problem] = ml.lint_dir(self.dir, shipped={2: (digest, "why")}, shipped_through=5)
        self.assertTrue(problem.startswith("V2__old.sql: changed since it shipped"), problem)

    def test_names_and_other_files(self):
        self.write("V1__ok.sql", "SELECT 1;\n")
        self.write("v2_bad.sql", "SELECT 1;\n")
        self.write("V3__conf.sql.conf", "executeInTransaction=false\n")
        self.assertEqual(
            ["v2_bad.sql: not a versioned migration name (V<n>__<words>.sql)"], ml.lint_dir(self.dir, shipped={})
        )

    @mock.patch.object(ml, "SHIPPED", {})
    def test_main_exit_codes(self):
        self.write("V1__ok.sql", "ALTER TABLE t ADD COLUMN c text;\n")
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(0, ml.main([self.dir]))
        self.assertIn("1 migrations: nothing destructive", out.getvalue())
        self.write("V2__bad.sql", "TRUNCATE t;\n")
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            self.assertEqual(1, ml.main([self.dir]))
        self.assertIn("V2__bad.sql:1: truncates a table", out.getvalue())
        self.assertIn("-- contract:", err.getvalue())


if __name__ == "__main__":
    unittest.main()
