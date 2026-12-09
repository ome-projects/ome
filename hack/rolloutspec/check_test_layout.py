#!/usr/bin/env python3
"""Check where Go unit tests live and which packages may write a rollout row.

In production packages under pkg/, cmd/, internal/ and scheduler/, tests
for foo.go belong in foo_test.go. A separate external package can use
foo_external_test.go. Shared files are helpers_test.go and its external
half, harness_<name>_test.go, export_test.go and the file declaring TestMain.
The scan skips test-only packages and testdata.

test-layout-baseline.txt lists existing extra files, one path per line.
A new extra file fails, as does an entry whose file is gone or now meets
the rule. --update-baseline removes those stale entries.

In the workload and InferenceReplica trees, each production file declaring
a function must also have a test file of its own.

Row writes. A row-mutation closure — `func(s *InstanceStatus) bool`, the
callback the status adapter applies — may be declared only in the status
package. Every other package decides and calls a named stamp: the
operation passes, the escalation pass, the reconcile root and the
InferenceReplica adapter hold no mutation closure of their own. The check
is an allow-list of writers per tree rather than a list of readers so that
a package added later is checked by default: the hold pass, the evidence
classifiers, the value types, the queries and the gang, audit and revision
helpers read the row and decide from it. They do not write it, and a
closure appearing in one of them is that separation breaking down. The
adapter's allow-list is empty: it persists whole objects through its own
status writer and applies the engine's stamps to rows, and authors none.

Two places outside the status package spell the callback's signature and
are not writers, which the check tells apart by shape rather than by
name. `types/input.go` declares the callback's TYPE on the adapter
contract, and `replay/rowstore.go` — the harness's in-memory store — takes
the callback as a PARAMETER; neither has a body, and a closure without a
body writes nothing. A closure that does not name its parameter,
`func(*InstanceStatus) bool { return false }`, is the no-op carrier a batch
preflight hangs its snapshot guard on; it cannot touch a row it cannot
refer to, so it is not a write either.

Usage:

    python3 check_test_layout.py [--repo .] [--baseline <file>]
    python3 check_test_layout.py --update-baseline   # drop the stale lines

Exits non-zero on any violation, printing one line per violation with the
file path and the rule it breaks.
"""

from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys
from collections import Counter
from dataclasses import dataclass
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import repocheck  # noqa: E402
from rolloutspec import layout_baseline  # noqa: E402

# The engine tree and the adapter tree.
WORKLOAD_ROOT = os.path.join("pkg", "controller", "v1beta1", "workload")
ADAPTER_ROOT = os.path.join("pkg", "controller", "v1beta1", "inferencereplica")

TREE_ROOTS = ("pkg", "cmd", "internal", "scheduler")
BASELINE = os.path.join(
    "hack", "rolloutspec", "test-layout-baseline.txt"
)


@dataclass(frozen=True)
class Root:
    """A tree the layout rule governs, and the packages under it that may
    author a row-mutation closure. Writer directories are repo-relative and
    matched exactly, not by prefix: a subpackage of a writer is a new package
    and is checked."""

    path: str
    row_writers: tuple[str, ...] = ()


ROOTS = (
    Root(WORKLOAD_ROOT, row_writers=(os.path.join(WORKLOAD_ROOT, "status"),)),
    Root(ADAPTER_ROOT),
)

# Directories Go does not compile; what they hold is fixture data.
TESTDATA = "testdata"

# A Go function declaration at the start of a line.
FUNC_DECL = re.compile(r"^func\b", re.MULTILINE)

# Comments and literals can contain examples of Go declarations.
GO_NONCODE = re.compile(
    r"""//[^\n]*|/\*.*?\*/|`[^`]*`|"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'""", re.S
)
PACKAGE = re.compile(r"[\s\ufeff]*package\s+(\w+)")
TEST_MAIN = re.compile(
    r"\bfunc\s+TestMain\s*\(\s*(?:\w+\s*)?\*\s*(?:\w+\s*\.\s*)?M\s*,?\s*\)"
    r"\s*(?:\(\s*\)\s*)?\{"
)

# A row-mutation closure literal: the callback the status adapter applies to
# one Instance row, with a body, on one line or spread over several. The
# parameter must be named — an unnamed parameter cannot reach the row — and
# the trailing brace is what separates authoring the closure from declaring
# the callback's type or taking it as a parameter, which the adapter
# contract (types/input.go) and the replay store (replay/rowstore.go)
# legitimately do.
ROW_MUTATION = re.compile(
    r"func\(\s*\w+\s+\*(?:\w+\.)?InstanceStatus\s*,?\s*\)\s*bool\s*\{"
)


def is_test_file(name: str) -> bool:
    return name.endswith("_test.go")


def declares_func(path: str) -> bool:
    """Whether the file declares at least one function."""
    with open(path, encoding="utf-8") as handle:
        return FUNC_DECL.search(handle.read()) is not None


def go_package(path: Path) -> str:
    match = PACKAGE.match(GO_NONCODE.sub(" ", path.read_text(encoding="utf-8")))
    return match[1] if match else ""


def external_half(directory: Path, stem: str, sources: set[str]) -> bool:
    package = go_package(directory / f"{stem}_external_test.go")
    if not package.endswith("_test"):
        return False
    plain = directory / f"{stem}_test.go"
    if plain.is_file() and go_package(plain) == package:
        return False
    internal = package.removesuffix("_test")
    return any(go_package(directory / f"{source}.go") == internal for source in sources)


def test_owner(directory: Path, test: str, sources: set[str]) -> str | None:
    stem = test.removesuffix("_test.go")
    if stem in sources:
        return stem
    if stem.endswith("_external"):
        owner = stem.removesuffix("_external")
        if owner in sources and external_half(directory, owner, {owner}):
            return owner
    return None


def shared_test(directory: Path, test: str, sources: set[str]) -> bool:
    if test in ("helpers_test.go", "export_test.go") or re.fullmatch(r"harness_.+_test\.go", test):
        return True
    if test == "helpers_external_test.go" and external_half(directory, "helpers", sources):
        return True
    text = (directory / test).read_text(encoding="utf-8")
    return "TestMain" in text and TEST_MAIN.search(GO_NONCODE.sub(" ", text)) is not None


def walk_packages(root: str):
    """Yield the Go files in each production package, skipping test fixtures."""
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = sorted(d for d in dirnames if d != TESTDATA)
        go_files = sorted(f for f in filenames if f.endswith(".go") and not f.startswith((".", "_")))
        production = [f for f in go_files if not is_test_file(f)]
        if not production:
            continue
        tests = [f for f in go_files if is_test_file(f)]
        yield dirpath, production, tests


def check_layout(repo: str, roots: tuple[Root, ...] = ROOTS, baseline: str = BASELINE,
                 base: str | None = None) -> list[str]:
    violations = check_names_tree_wide(repo, baseline, base=base)
    for root in roots:
        violations.extend(_missing_tests(repo, root.path))
    return violations


def _missing_tests(repo: str, root_path: str) -> list[str]:
    root = os.path.join(repo, root_path)
    if not os.path.isdir(root):
        return [f"{root_path}: no such directory under {repo}"]

    violations: list[str] = []
    for dirpath, production, tests in walk_packages(root):
        rel = os.path.relpath(dirpath, repo)

        owes_test = {
            name[: -len(".go")]
            for name in production
            if declares_func(os.path.join(dirpath, name))
        }
        known = {name[: -len(".go")] for name in production}

        tested = {test_owner(Path(dirpath), test, known) for test in tests}
        for stem in sorted(owes_test - tested):
            violations.append(
                f"{os.path.join(rel, stem + '.go')}: declares functions and has "
                f"no {stem}_test.go"
            )
    return violations


def extra_test_files(repo: str, tree_roots: tuple[str, ...] = TREE_ROOTS) -> dict[str, str]:
    """Return each extra file's repository path and the rule it breaks."""
    found: dict[str, str] = {}
    for tree in tree_roots:
        for dirpath, production, tests in walk_packages(os.path.join(repo, tree)):
            directory = Path(dirpath)
            known = {name.removesuffix(".go") for name in production}
            for test in tests:
                if test_owner(directory, test, known) or shared_test(directory, test, known):
                    continue
                rel = (directory / test).relative_to(repo).as_posix()
                stem = test.removesuffix("_test.go")
                stems = (source for source in known if stem.startswith(source + "_"))
                owner = max(stems, key=len, default=None)
                if owner:
                    found[rel] = f"{rel}: keep tests for {owner}.go in {owner}_test.go or its separate external half."
                else:
                    found[rel] = f"{rel} names no production file, so move its tests to the matching <file>_test.go."
    return found


def check_names_tree_wide(
    repo: str,
    baseline: str = BASELINE,
    tree_roots: tuple[str, ...] = TREE_ROOTS,
    base: str | None = None,
) -> list[str]:
    """Report new extra files and stale entries in the list of exceptions."""
    baseline_path = os.path.join(repo, baseline)
    if not os.path.isfile(baseline_path):
        return [f"{baseline}: no such file under {repo}"]
    recorded = repocheck.ShrinkingBaseline(baseline_path)
    extra = extra_test_files(repo, tree_roots)
    violations = [extra[path] for path in recorded.unlisted(extra)]
    for path, copies in Counter(recorded.entries).items():
        if copies > 1:
            violations.append(f"{path}: keep one line for this test file in {baseline}.")
    if base:
        try:
            added = layout_baseline.new_entries(repo, baseline, base, recorded.entries, tree_roots, extra_test_files)
        except subprocess.CalledProcessError:
            return violations + [f"{baseline}: could not read the test file list at the merge base with {base}."]
        for path in added:
            violations.append(f"{path}: remove this new exception from {baseline} and use the matching test file.")
    for stale in recorded.stale(extra):
        violations.append(f"{stale}: remove the line from {baseline} because this path needs no exception.")
    return violations


def update_baseline(repo: str, baseline: str = BASELINE) -> int:
    """Drop stale paths and return the number removed."""
    recorded = repocheck.ShrinkingBaseline(os.path.join(repo, baseline))
    return recorded.rewrite(extra_test_files(repo))


def check_row_writers(repo: str, roots: tuple[Root, ...] = ROOTS) -> list[str]:
    violations: list[str] = []
    for root in roots:
        allowed = {os.path.normpath(os.path.join(repo, d)) for d in root.row_writers}
        where = ", ".join(root.row_writers) if root.row_writers else "none under " + root.path
        for dirpath, production, _ in walk_packages(os.path.join(repo, root.path)):
            if os.path.normpath(dirpath) in allowed:
                continue
            for name in production:
                path = os.path.join(dirpath, name)
                with open(path, encoding="utf-8") as handle:
                    if ROW_MUTATION.search(handle.read()):
                        violations.append(
                            f"{os.path.relpath(path, repo)}: declares a row-mutation "
                            f"closure outside the package that writes rows "
                            f"({where})"
                        )
    return violations


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", default=".", help="repository root")
    parser.add_argument("--base", help="compare the exceptions with the merge base of this Git ref and HEAD")
    parser.add_argument(
        "--baseline", default=BASELINE, help=f"the baseline file, repo-relative (default: {BASELINE})"
    )
    parser.add_argument(
        "--update-baseline",
        action="store_true",
        help="drop the baseline lines that match nothing any more, add none, and exit",
    )
    args = parser.parse_args(argv)

    if args.update_baseline:
        dropped = update_baseline(args.repo, args.baseline)
        print(f"✅ test layout baseline: {dropped} stale line(s) dropped from {args.baseline}")
        return 0

    base = args.base
    if base is None and args.baseline == BASELINE and (Path(args.repo) / ".git").exists():
        head = subprocess.run(["git", "-C", args.repo, "rev-parse", "--verify", "-q", "HEAD"],
                              stdout=subprocess.DEVNULL)
        if head.returncode == 0:
            base = "HEAD"
    violations = check_layout(args.repo, baseline=args.baseline, base=base) + check_row_writers(args.repo)
    if violations:
        print(f"❌ test layout: {len(violations)} violation(s)", file=sys.stderr)
        for line in violations:
            print(f"  {line}", file=sys.stderr)
        return 1
    print("✅ test layout: test files named for production files, rows written in one place")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
