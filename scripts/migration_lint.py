#!/usr/bin/env python3
"""Fails on a Flyway migration that would break the release still running beside it.

A rolling deploy runs the migrations first and then replaces the instances one at a time, so for
a while the previous release works on the new schema. A migration may therefore only expand the
schema (new tables, new nullable or defaulted columns, new indexes, relaxed constraints); taking
something away is a contract step, shipped a release after the code stopped using it. This lint
finds the statements that take something away:

- DROP TABLE, VIEW, MATERIALIZED VIEW, SEQUENCE, TYPE, DOMAIN or SCHEMA;
- ALTER TABLE ... DROP [COLUMN] (DROP CONSTRAINT is fine: it only relaxes);
- a RENAME of a table, view, sequence, type, column or enum value, and SET SCHEMA;
- ALTER COLUMN ... [SET DATA] TYPE;
- ALTER COLUMN ... SET NOT NULL, and ADD COLUMN ... NOT NULL without a DEFAULT (the previous
  release's inserts don't set it);
- TRUNCATE and DELETE FROM.

Statements inside a DO block run at migration time and are checked like the others; the bodies
of CREATE FUNCTION are not, nor SQL built at run time with EXECUTE.

A destructive statement passes when the comment right above it (between it and the statement
before) holds a contract marker that says why no running release still needs what it removes:

    -- contract: 0.3.0 stopped reading orders.legacy_state; this drops it.
    ALTER TABLE orders DROP COLUMN legacy_state;

A marker above a statement that isn't destructive fails too, so markers stay meaningful.

Migrations up to V58 shipped before this lint existed and can't be edited without changing
their Flyway checksums, so the destructive ones are listed in SHIPPED with why each was safe,
pinned by the file's SHA-256. The list is closed: an entry above V58 fails.

Python 3.10+, standard library only.
"""

import argparse
import hashlib
import os
import re
import sys

MIGRATIONS = "src/main/resources/db/migration"

MARKER = re.compile(r"^\s*contract:\s*(\S.*?)\s*$", re.IGNORECASE)
FILE_NAME = re.compile(r"^V([0-9]+)__\w+\.sql$")

# Shipped migrations with destructive statements, by version: (SHA-256 of the file, why the
# release before it kept working). Its own test covers the upgrade.
SHIPPED_THROUGH = 58
SHIPPED = {
    39: (
        "2b82f09deb047ed0e05c951423179a3318e4278ea2c07c11e4613f8a03173995",
        "Renames the outbox to outbox_legacy and creates the partitioned outbox under the old "
        "name in the same transaction, so every release finds an outbox with the same columns; "
        "outbox_legacy is dropped only when it is empty (OutboxPartitionMigrationTest).",
    ),
}


class Finding:
    def __init__(self, path, line, what, statement):
        self.path, self.line, self.what, self.statement = path, line, what, statement

    def __str__(self):
        text = self.statement if len(self.statement) <= 100 else self.statement[:97] + "..."
        return f"{self.path}:{self.line}: {self.what}: {text}"


class Statement:
    """One statement: its text with comments and string contents removed (upper-cased, spaces
    collapsed), the line it starts on, the marker above it, and its dollar-quoted bodies."""

    def __init__(self, text, line, marker, bodies):
        self.text, self.line, self.marker, self.bodies = text, line, marker, bodies


def split(sql, first_line=1):
    """Splits PostgreSQL text into Statements, minding comments, quotes and dollar quotes."""
    out = []
    buf, bodies, comments = [], [], []
    start = None
    line = first_line
    i, n = 0, len(sql)

    def flush():
        nonlocal buf, bodies, comments, start
        text = " ".join("".join(buf).split()).upper()
        if text:
            marker = None
            for c in comments:
                m = MARKER.match(c)
                if m:
                    marker = m.group(1)
            out.append(Statement(text, start, marker, bodies))
        buf, bodies, comments, start = [], [], [], None

    while i < n:
        ch = sql[i]
        if ch == "\n":
            line += 1
            buf.append(" ")
            i += 1
        elif sql.startswith("--", i):
            end = sql.find("\n", i)
            end = n if end < 0 else end
            if start is None:
                comments.append(sql[i + 2 : end])
            i = end
        elif sql.startswith("/*", i):
            depth, j = 1, i + 2
            while j < n and depth:
                if sql.startswith("/*", j):
                    depth, j = depth + 1, j + 2
                elif sql.startswith("*/", j):
                    depth, j = depth - 1, j + 2
                else:
                    j += 1
            body = sql[i + 2 : j - 2]
            if start is None:
                comments.extend(body.split("\n"))
            line += body.count("\n")
            buf.append(" ")
            i = j
        elif ch == "'" or ch == '"':
            escapes = ch == "'" and i > 0 and sql[i - 1] in "eE"
            j = i + 1
            while j < n:
                if escapes and sql[j] == "\\":
                    j += 2
                elif sql[j] == ch and sql.startswith(ch * 2, j):
                    j += 2
                elif sql[j] == ch:
                    break
                else:
                    j += 1
            if start is None:
                start = line
            # Identifiers keep their text; string contents can't be statements.
            buf.append(sql[i : j + 1] if ch == '"' else "''")
            line += sql.count("\n", i, j + 1)
            i = j + 1
        elif ch == "$" and (m := re.match(r"\$([A-Za-z_][A-Za-z0-9_]*)?\$", sql[i:])):
            tag = m.group(0)
            end = sql.find(tag, i + len(tag))
            end = n if end < 0 else end
            if start is None:
                start = line
            bodies.append((sql[i + len(tag) : end], line))
            buf.append(" $BODY$ ")
            line += sql.count("\n", i, end + len(tag))
            i = end + len(tag)
        elif ch == ";":
            flush()
            i += 1
        else:
            if start is None and not ch.isspace():
                start = line
            buf.append(ch)
            i += 1
    flush()
    return out


def top_level(text, sep=","):
    """Splits text on sep outside parentheses."""
    parts, depth, cur = [], 0, []
    for ch in text:
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        if ch == sep and depth == 0:
            parts.append("".join(cur).strip())
            cur = []
        else:
            cur.append(ch)
    parts.append("".join(cur).strip())
    return [p for p in parts if p]


NAME = r'(?:"[^"]*"|[A-Z_][A-Z0-9_$]*)(?:\.(?:"[^"]*"|[A-Z_][A-Z0-9_$]*))?'
DROP_OBJECT = re.compile(r"\bDROP\s+(TABLE|VIEW|MATERIALIZED\s+VIEW|SEQUENCE|TYPE|DOMAIN|SCHEMA)\b")
ALTER_TABLE = re.compile(
    rf"\bALTER\s+TABLE\s+(?:IF\s+EXISTS\s+)?(?:ONLY\s+)?{NAME}\s*\*?\s+(.*)$", re.DOTALL
)
ALTER_OTHER_RENAME = re.compile(
    rf"\bALTER\s+(VIEW|MATERIALIZED\s+VIEW|SEQUENCE|TYPE|DOMAIN)\s+(?:IF\s+EXISTS\s+)?{NAME}\s+"
    r"(RENAME\s+(?!CONSTRAINT\b)|SET\s+SCHEMA\b)"
)
TRUNCATE = re.compile(r"(?:^|[\s;])TRUNCATE\b")
DELETE = re.compile(r"\bDELETE\s+FROM\b")
TABLE_CONSTRAINT = re.compile(r"^(CONSTRAINT|PRIMARY|UNIQUE|CHECK|FOREIGN|EXCLUDE)\b")


def table_actions(action):
    """What a single ALTER TABLE action takes away, or None."""
    if re.match(r"^DROP\s+(?!CONSTRAINT\b)", action):
        return "drops a column"
    if re.match(r"^RENAME\s+(?!CONSTRAINT\b)", action):
        return "renames a table or column"
    if re.match(r"^SET\s+SCHEMA\b", action):
        return "moves a table to another schema"
    alter = re.match(rf"^ALTER\s+(?:COLUMN\s+)?{NAME}\s+(.*)$", action, re.DOTALL)
    if alter:
        rest = alter.group(1)
        if re.match(r"^(SET\s+DATA\s+)?TYPE\b", rest):
            return "changes a column's type"
        if re.match(r"^SET\s+NOT\s+NULL\b", rest):
            return "makes a column NOT NULL"
    add = re.match(r"^ADD\s+(?!(CONSTRAINT|PRIMARY|UNIQUE|CHECK|FOREIGN|EXCLUDE)\b)(.*)$", action)
    if add:
        column = re.sub(r"^COLUMN\s+", "", add.group(2))
        if not TABLE_CONSTRAINT.match(column) and re.search(r"\bNOT\s+NULL\b", column):
            if not re.search(r"\b(DEFAULT|GENERATED)\b", column):
                return "adds a NOT NULL column without a DEFAULT"
    return None


def destructive(text):
    """What a statement (as split() leaves it) takes away: a list of descriptions."""
    found = []
    m = DROP_OBJECT.search(text)
    if m:
        found.append(f"drops a {' '.join(m.group(1).split()).lower()}")
    m = ALTER_TABLE.search(text)
    if m:
        for action in top_level(m.group(1)):
            what = table_actions(action)
            if what:
                found.append(what)
    m = ALTER_OTHER_RENAME.search(text)
    if m:
        kind = " ".join(m.group(1).split()).lower()
        found.append(f"renames a {kind}" if m.group(2).startswith("RENAME") else f"moves a {kind}")
    if TRUNCATE.search(text):
        found.append("truncates a table")
    if DELETE.search(text):
        found.append("deletes rows")
    return found


def lint_sql(path, sql):
    """(findings, markers) for one migration: unmarked destructive statements, and markers above
    statements that take nothing away."""
    findings, stale = [], []
    for st in split(sql):
        hits = [(st.line, w, st.text) for w in destructive(st.text)]
        # A DO block runs its body now; CREATE FUNCTION only stores its body.
        if re.match(r"^DO\b", st.text):
            for body, line in st.bodies:
                for inner in split(body, line):
                    hits.extend((inner.line, w, inner.text) for w in destructive(inner.text))
        if hits and st.marker is None:
            findings.extend(Finding(path, *hit) for hit in dict.fromkeys(hits))
        elif st.marker is not None and not hits:
            stale.append(Finding(path, st.line, "contract marker above a statement that removes nothing", st.text))
    return findings, stale


def sha256(path):
    with open(path, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


def lint_dir(directory, shipped=None, shipped_through=SHIPPED_THROUGH):
    """Every problem in a migration directory, as printable lines."""
    shipped = SHIPPED if shipped is None else shipped
    problems = []
    seen = {}
    for name in sorted(os.listdir(directory)):
        if not name.endswith(".sql"):
            continue
        m = FILE_NAME.match(name)
        if not m:
            problems.append(f"{name}: not a versioned migration name (V<n>__<words>.sql)")
            continue
        version = int(m.group(1))
        path = os.path.join(directory, name)
        with open(path, encoding="utf-8") as f:
            findings, stale = lint_sql(name, f.read())
        seen[version] = (path, bool(findings))
        if version in shipped:
            digest, _ = shipped[version]
            if version > shipped_through:
                problems.append(
                    f"{name}: SHIPPED lists V{version}, but only migrations up to V{shipped_through} "
                    "may be listed; mark each destructive statement with a contract comment instead"
                )
            elif sha256(path) != digest:
                problems.append(f"{name}: changed since it shipped (SHA-256 {sha256(path)})")
            elif not findings:
                problems.append(f"{name}: listed in SHIPPED but has no destructive statement")
            problems.extend(str(s) for s in stale)
            continue
        problems.extend(str(f) for f in findings + stale)
    for version in sorted(set(shipped) - set(seen)):
        problems.append(f"V{version}: listed in SHIPPED but no such migration")
    return problems


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("directory", nargs="?", default=MIGRATIONS, help=f"default: {MIGRATIONS}")
    args = ap.parse_args(argv)
    problems = lint_dir(args.directory)
    for p in problems:
        print(p)
    if problems:
        print(
            f"\n{len(problems)} problem(s). A migration may only expand the schema while the previous "
            "release still runs on it. Ship the removal a release after the code stops using it, "
            "with a comment right above the statement:\n    -- contract: <why no running release "
            "needs it>",
            file=sys.stderr,
        )
        return 1
    count = len([n for n in os.listdir(args.directory) if n.endswith(".sql")])
    print(f"{count} migrations: nothing destructive without a contract marker")
    return 0


if __name__ == "__main__":
    sys.exit(main())
