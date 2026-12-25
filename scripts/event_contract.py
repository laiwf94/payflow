#!/usr/bin/env python3
"""Checks that the event schemas stay backward compatible with the ones already published.

The schemas live in src/main/resources/static/events/v<N>/, one file per event type named after
it (order.completed.json) plus shared definitions (envelope.json, order-event.json). An event
type at a version is a contract: once it has been on main or in a release, every event a newer
payflow writes under that type and version must still be valid against it, so a consumer written
against it keeps working. A change a consumer could not ignore goes into a new version's file
beside the old one, never into the old one.

The rules, for each (type, version) the baseline has:

- it is still there;
- a property it declares is still declared, a required one is still required, and each keeps
  its type;
- a const, an enum or a pattern lets through no value it didn't before (a new value of an enum
  is a value old consumers have no branch for);
- a minimum, maximum, minLength, maxLength, minItems or maxItems is not relaxed;
- new properties are allowed: consumers must ignore fields they don't know.

The baselines are the newest vX.Y.Z tag reachable from the parent commit, when it has schemas,
and the parent commit itself, so main never takes an incompatible change between releases
either. --against names a baseline instead. Python 3.10+, standard library only.
"""

import argparse
import json
import os
import re
import subprocess
import sys

SCHEMAS = "src/main/resources/static/events"

# Keywords the schemas may use. Anything else fails, so the check never silently ignores a
# constraint it doesn't understand.
ANNOTATIONS = {"$schema", "title", "description"}
STRUCTURE = {"$ref", "allOf", "$defs"}
CONSTRAINTS = {
    "type",
    "properties",
    "required",
    "enum",
    "const",
    "pattern",
    "minimum",
    "maximum",
    "minLength",
    "maxLength",
    "minItems",
    "maxItems",
    "items",
}
LOWER = ("minimum", "minLength", "minItems")
UPPER = ("maximum", "maxLength", "maxItems")

VERSION_DIR = re.compile(r"^v([1-9][0-9]*)$")
RELEASE_TAG = re.compile(r"^v[0-9]+\.[0-9]+\.[0-9]+$")


class SchemaError(Exception):
    """A schema the check can't read: a bad $ref, an unknown keyword, contradicting branches."""


def load_dir(root):
    """Every .json file under root, by its path relative to root with / separators."""
    docs = {}
    for dirpath, _, files in os.walk(root):
        for name in files:
            if name.endswith(".json"):
                path = os.path.join(dirpath, name)
                rel = os.path.relpath(path, root).replace(os.sep, "/")
                with open(path, encoding="utf-8") as f:
                    docs[rel] = json.load(f)
    return docs


def git(repo, *args):
    return subprocess.run(
        ["git", "-C", repo, *args], check=True, capture_output=True, text=True
    ).stdout


def load_ref(repo, ref, root=SCHEMAS):
    """The schemas as they were at a git ref; empty when the ref has none."""
    names = git(repo, "ls-tree", "-r", "--name-only", ref, "--", root).split()
    docs = {}
    for name in names:
        if name.endswith(".json"):
            text = git(repo, "show", f"{ref}:{name}")
            docs[name[len(root) + 1 :]] = json.loads(text)
    return docs


def resolve(docs, current, ref):
    """The file and schema a $ref names, relative to the file it appears in."""
    target, _, fragment = ref.partition("#")
    if target:
        file = os.path.normpath(os.path.join(os.path.dirname(current), target)).replace(
            os.sep, "/"
        )
    else:
        file = current
    if file not in docs:
        raise SchemaError(f"{current}: $ref {ref} names no schema")
    node = docs[file]
    for part in [p for p in fragment.split("/") if p]:
        if not isinstance(node, dict) or part not in node:
            raise SchemaError(f"{current}: $ref {ref} doesn't resolve")
        node = node[part]
    return file, node


def flatten(docs, file, schema, seen=()):
    """
    The schema with every $ref and allOf folded in: one plain dict of constraints, its properties
    and items flattened the same way. pattern becomes a sorted list, since branches may each add
    one.
    """
    if not isinstance(schema, dict):
        raise SchemaError(f"{file}: a schema must be an object")
    unknown = set(schema) - ANNOTATIONS - STRUCTURE - CONSTRAINTS
    if unknown:
        raise SchemaError(f"{file}: unsupported keywords {sorted(unknown)}")
    parts = []
    if "$ref" in schema:
        key = (file, schema["$ref"])
        if key in seen:
            raise SchemaError(f"{file}: $ref {schema['$ref']} is circular")
        target_file, target = resolve(docs, file, schema["$ref"])
        parts.append(flatten(docs, target_file, target, seen + (key,)))
    for branch in schema.get("allOf", []):
        parts.append(flatten(docs, file, branch, seen))
    own = {}
    for k in CONSTRAINTS & set(schema):
        v = schema[k]
        if k == "properties":
            own[k] = {name: flatten(docs, file, s, seen) for name, s in v.items()}
        elif k == "items":
            own[k] = flatten(docs, file, v, seen)
        elif k == "pattern":
            own[k] = [v]
        elif k == "required":
            own[k] = sorted(set(v))
        else:
            own[k] = v
    parts.append(own)
    out = {}
    for p in parts:
        out = merge(out, p, file)
    return out


def merge(a, b, file):
    """Both sets of constraints at once, as allOf means."""
    out = dict(a)
    for k, v in b.items():
        if k not in out:
            out[k] = v
        elif k == "properties":
            props = dict(out[k])
            for name, s in v.items():
                props[name] = merge(props[name], s, file) if name in props else s
            out[k] = props
        elif k == "items":
            out[k] = merge(out[k], v, file)
        elif k in ("required", "pattern"):
            out[k] = sorted(set(out[k]) | set(v))
        elif k == "enum":
            out[k] = [x for x in out[k] if x in v]
        elif k in LOWER:
            out[k] = max(out[k], v)
        elif k in UPPER:
            out[k] = min(out[k], v)
        elif out[k] != v:
            raise SchemaError(f"{file}: allOf branches disagree on {k}: {out[k]!r} and {v!r}")
    if "const" in out and "enum" in out and out["const"] not in out["enum"]:
        raise SchemaError(f"{file}: const {out['const']!r} is not one of its enum {out['enum']}")
    return out


def contracts(docs):
    """
    The event types the schemas define, by (type, version): every file whose flattened schema
    fixes event_type with a const. Checks that the file is v<version>/<type>.json.
    """
    out = {}
    for name in sorted(docs):
        flat = flatten(docs, name, docs[name])
        props = flat.get("properties", {})
        if "const" not in props.get("event_type", {}):
            continue
        etype = props["event_type"]["const"]
        version = props.get("event_version", {}).get("const")
        if not isinstance(version, int):
            raise SchemaError(f"{name}: an event schema fixes event_version with a const")
        directory, _, base = name.rpartition("/")
        m = VERSION_DIR.match(directory)
        if not m or int(m.group(1)) != version or base != etype + ".json":
            raise SchemaError(f"{name}: {etype} version {version} belongs in v{version}/{etype}.json")
        out[(etype, version)] = flat
    return out


def values(s):
    """The values a schema allows when it lists them, else None."""
    if "const" in s:
        return [s["const"]]
    if "enum" in s:
        return list(s["enum"])
    return None


def within(keyword, bound, value):
    """Whether one listed value keeps a bound: a const or enum needs no bound of its own."""
    if keyword in ("minimum", "maximum"):
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return False
        measure = value
    elif keyword in ("minLength", "maxLength"):
        if not isinstance(value, str):
            return False
        measure = len(value)
    else:
        if not isinstance(value, list):
            return False
        measure = len(value)
    return measure >= bound if keyword in LOWER else measure <= bound


def compare(old, new, path):
    """Why `new` accepts something `old` didn't: one line per problem, none when compatible."""
    problems = []
    if "type" in old and new.get("type") != old["type"]:
        problems.append(f"{path}: type {old['type']} became {new.get('type', 'anything')}")
        return problems
    old_values, new_values = values(old), values(new)
    if old_values is not None:
        if new_values is None:
            problems.append(f"{path}: allowed only {old_values}, now allows any value")
        else:
            added = [v for v in new_values if v not in old_values]
            if added:
                problems.append(f"{path}: allows new values {added}")
    for p in old.get("pattern", []):
        if p in new.get("pattern", []):
            continue
        if new_values is not None and all(
            isinstance(v, str) and re.search(p, v) for v in new_values
        ):
            continue
        problems.append(f"{path}: pattern {p} was dropped or changed")
    for k in LOWER + UPPER:
        if k not in old or (new_values is not None and all(within(k, old[k], v) for v in new_values)):
            continue
        lower = k in LOWER
        bound = new.get(k, float("-inf") if lower else float("inf"))
        if (bound < old[k]) if lower else (bound > old[k]):
            problems.append(f"{path}: {k} {old[k]} relaxed to {new.get(k, 'none')}")
    for name in old.get("required", []):
        if name not in new.get("required", []):
            problems.append(f"{path}: {name} is no longer required")
    new_props = new.get("properties", {})
    for name, s in old.get("properties", {}).items():
        if name not in new_props:
            problems.append(f"{path}.{name}: no longer declared")
        else:
            problems.extend(compare(s, new_props[name], f"{path}.{name}"))
    if "items" in old:
        if "items" not in new:
            problems.append(f"{path}[]: items no longer constrained")
        else:
            problems.extend(compare(old["items"], new["items"], f"{path}[]"))
    return problems


def check(old_docs, new_docs):
    """Every incompatibility between two sets of schemas."""
    old, new = contracts(old_docs), contracts(new_docs)
    problems = []
    for key in sorted(old):
        etype, version = key
        label = f"{etype} v{version}"
        if key not in new:
            problems.append(f"{label}: removed")
        else:
            problems.extend(compare(old[key], new[key], label))
    return problems


def baselines(repo, root=SCHEMAS):
    """(label, ref) for the last release that has schemas and for the parent commit, if it has."""
    try:
        git(repo, "rev-parse", "--verify", "--quiet", "HEAD^{commit}")
        parent = git(repo, "rev-parse", "--verify", "--quiet", "HEAD^").strip()
    except subprocess.CalledProcessError:
        raise SystemExit(
            "event contract: HEAD has no parent here; fetch the whole history (fetch-depth: 0)"
        )
    if git(repo, "rev-parse", "--is-shallow-repository").strip() == "true":
        raise SystemExit("event contract: the clone is shallow; fetch the whole history")
    out = []
    tags = git(repo, "tag", "--merged", parent, "--list", "v*", "--sort=-v:refname").split()
    for tag in tags:
        if RELEASE_TAG.match(tag) and git(repo, "ls-tree", "--name-only", tag, "--", root).strip():
            out.append((f"release {tag}", tag))
            break
    if git(repo, "ls-tree", "--name-only", parent, "--", root).strip():
        out.append((f"parent commit {parent[:12]}", parent))
    return out


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--repo", default=".", help="the git checkout (default: .)")
    ap.add_argument("--schemas", default=None, help=f"the current schemas (default: {SCHEMAS})")
    ap.add_argument("--against", action="append", help="a git ref to compare with; repeatable")
    args = ap.parse_args(argv)
    current = load_dir(args.schemas or os.path.join(args.repo, SCHEMAS))
    types = contracts(current)
    print(f"event contract: {len(types)} event types in {len(current)} schema files")
    refs = [(f"ref {r}", r) for r in args.against] if args.against else baselines(args.repo)
    if not refs:
        print("event contract: no earlier schemas to compare with")
        return 0
    failed = False
    for label, ref in refs:
        old = load_ref(args.repo, ref)
        problems = check(old, current)
        if problems:
            failed = True
            print(f"event contract: incompatible with {label}:")
            for p in problems:
                print(f"  {p}")
        else:
            print(f"event contract: compatible with {label} ({len(contracts(old))} event types)")
    return 1 if failed else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except SchemaError as e:
        print(f"event contract: {e}", file=sys.stderr)
        sys.exit(2)
