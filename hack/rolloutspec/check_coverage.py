#!/usr/bin/env python3
"""Check that a machine's cells and the Go tests point at each other.

Coverage is recorded twice, on purpose, and the two halves can drift:

  * a cell names the checks that prove it, in `coverage.unit`/`cluster`/`kind`;
  * a Go test names the cells it exercises, in a `// Cells: <id>, <id>`
    comment above the test function.

Neither half is derivable from the other, so each is checked against
something real. A `coverage.unit` name must resolve to a Go test function
that exists under `pkg/` or `tests/`: a renamed or deleted test otherwise
leaves a cell claiming proof that no longer runs. A name of the form
`TestFunc/subtest` names one row of a table test and resolves through its
function part. A `// Cells:` id must resolve to a grid cell: a mistyped or
stale coordinate otherwise points a reader at nothing. Only the ids whose
machine prefix is the rendered machine are checked against its grid; the
others belong to another machine's render. `cluster` entries are names of
tests that run on a real cluster, and `kind` entries name suite specs.
Neither is a Go function, and neither is resolved here.

A replay scenario records coverage the same two ways: the cell names the
scenario in `coverage.replay`, and the scenario names the cells it drives
in its own `cells:` list. A `coverage.replay` name must resolve to a
scenario file under tests/rolloutspec/replay/scenarios, the same way a
`coverage.unit` name must resolve to a Go test. The other direction — that
a scenario's cited ids are real grid coordinates — is gated in Go by the
replay suite's TestCellCitationsResolve.

Transitions are checked the same way, in the lane the replay harness
cannot reach. An `lane: adapter` transition is decided on an input only
the InferenceReplica adapter produces, so no replay scenario can drive
it; instead a Go test names it in an `// Arrows: <id>, <id>` comment
above the test function. Every adapter-lane transition must be named by
at least one such test, every cited arrow must be a declared transition,
and a workload-lane arrow may not be cited at all — the replay lane's
own coverage test owns those. The arrow check runs for a machine that
declares at least one adapter-lane transition; a machine with none has no
arrow a Go test could be naming.

The third output is informational: per machine, how many decided cells
carry coverage and which ones do not. That is the remaining work, not a
failure — the frozen contract in the rolloutspec validator is what turns
it into one, once a machine is frozen.

Some coverage entries may live in a credits file instead of a row of the
tables. `--credits <file>` reads that file. Each entry names a machine, a
row by its state and event, a coverage kind, and the names under `cases`.
The entries of the rendered machine are resolved as a cell's are: a `unit`
entry against the Go tests, a `replay` entry against the scenarios. The
file is YAML:

    credits:
      - machine: instance
        state: Ready
        event: pod.deleted
        kind: unit
        cases: [TestSomething]

Usage:

    go run ./hack/rolloutspec/cmd/rolloutspec-grid \\
        --machine instance --format json --out /tmp/instance.grid.json
    python3 hack/rolloutspec/check_coverage.py \\
        --grid /tmp/instance.grid.json --repo . [--credits <file>]
"""

import argparse
import json
import re
import sys
from pathlib import Path

DECIDED = "decided"
NA = "n/a"

# Source roots a coverage.unit name may be defined in, and the root whose
# tests may cite cell ids.
TEST_ROOTS = ("pkg", "tests")
CELL_REF_ROOT = "pkg"

# Where a coverage.replay name resolves to, and the kinds of coverage a
# decided cell may carry.
REPLAY_SCENARIO_DIR = "tests/rolloutspec/replay/scenarios"
# The InferenceService pass has its own replay lane; a coverage.replay name
# may resolve to a scenario of either.
ISVC_REPLAY_SCENARIO_DIR = "tests/rolloutspec/isvcreplay/scenarios"
REPLAY_SCENARIO_DIRS = (REPLAY_SCENARIO_DIR, ISVC_REPLAY_SCENARIO_DIR)
COVERAGE_KINDS = ("unit", "cluster", "kind", "replay")

CELLS_COMMENT = re.compile(r"^\s*//\s*Cells:(.*)$")
ARROWS_COMMENT = re.compile(r"^\s*//\s*Arrows:(.*)$")
ADAPTER_LANE = "adapter"
GO_FUNC = re.compile(r"^func\s+([A-Za-z_][A-Za-z0-9_]*)\s*\(", re.MULTILINE)


def _roots():
    return ", ".join(f"{r}/" for r in TEST_ROOTS)


def parse_id_comment(line, pattern):
    """Return the ids a citation line cites, or None if the line is not one.

    `pattern` is CELLS_COMMENT for a `// Cells:` line or ARROWS_COMMENT for
    an `// Arrows:` line. An empty list means the line is such a comment
    that cites nothing.
    """
    m = pattern.match(line)
    if not m:
        return None
    return [part.strip() for part in m.group(1).split(",") if part.strip()]


def go_test_funcs(repo):
    """Collect every function name declared in a _test.go file under repo."""
    names = set()
    for root in TEST_ROOTS:
        for path in sorted(Path(repo).joinpath(root).rglob("*_test.go")):
            names.update(GO_FUNC.findall(path.read_text(encoding="utf-8", errors="replace")))
    return names


def replay_scenarios(repo):
    """Collect the scenario names available to a coverage.replay entry."""
    names = set()
    for directory in REPLAY_SCENARIO_DIRS:
        names.update(path.stem for path in Path(repo).joinpath(directory).glob("*.yaml"))
    return names


def comment_refs(repo, pattern):
    """Collect (path, line number, id) for every citation of one kind.

    `pattern` is CELLS_COMMENT or ARROWS_COMMENT; the `_test.go` files under
    CELL_REF_ROOT are read in path order.
    """
    out = []
    base = Path(repo)
    for path in sorted(base.joinpath(CELL_REF_ROOT).rglob("*_test.go")):
        text = path.read_text(encoding="utf-8", errors="replace")
        for lineno, line in enumerate(text.splitlines(), start=1):
            ids = parse_id_comment(line, pattern)
            if not ids:
                continue
            rel = path.relative_to(base).as_posix()
            out.extend((rel, lineno, ref) for ref in ids)
    return out


def has_adapter_lane(transitions):
    """Report whether a machine declares an edge only an adapter test can drive."""
    return any((t.get("lane") or "workload") == ADAPTER_LANE for t in transitions)


def check_arrows(transitions, refs, planned_states=()):
    """Return the violations between adapter-lane transitions and their tests.

    An adapter-lane arrow leaving a planned state owes no tagged test: the
    adapter cannot build a row the engine does not resolve. Dropping the
    planned marker is what makes the test owed.
    """
    problems = []
    lanes = {t["id"]: t.get("lane") or "workload" for t in transitions}
    planned = {t["id"] for t in transitions if t.get("from") in set(planned_states)}
    cited = set()
    for path, lineno, aid in refs:
        if aid not in lanes:
            problems.append(f"{path}:{lineno}: Arrows comment references unknown transition {aid}")
            continue
        if lanes[aid] != ADAPTER_LANE:
            problems.append(
                f"{path}:{lineno}: Arrows comment names {aid}, which is a workload-lane "
                f"transition; the replay lane owns its coverage"
            )
            continue
        cited.add(aid)
    for aid, lane in sorted(lanes.items()):
        if lane == ADAPTER_LANE and aid not in cited and aid not in planned:
            problems.append(
                f"{aid}: adapter-lane transition is named by no Go test in an // Arrows: comment"
            )
    return problems


def unit_func(name):
    """Return the Go function a coverage.unit name resolves through.

    A plain name is the function; `TestFunc/subtest` names one row of a
    table test and resolves through `TestFunc`.
    """
    return name.split("/", 1)[0]


def check(grid, funcs, refs, scenarios=(), machine=None):
    """Return the list of violation messages, empty when the two agree.

    machine, when given, scopes the `// Cells:` citations: an id whose
    machine prefix differs belongs to another machine's grid and is left
    to that machine's render.
    """
    problems = []
    scenarios = set(scenarios)
    for cell in grid:
        if cell.get("status") != DECIDED:
            continue
        coverage = cell.get("coverage") or {}
        for name in coverage.get("unit") or []:
            if unit_func(name) not in funcs:
                problems.append(
                    f"{cell['id']}: coverage.unit names {name}, "
                    f"which is no Go test function under {_roots()}"
                )
        for name in coverage.get("replay") or []:
            if name not in scenarios:
                problems.append(
                    f"{cell['id']}: coverage.replay names {name}, "
                    f"which is no scenario under {' or '.join(REPLAY_SCENARIO_DIRS)}"
                )
    ids = {cell.get("id") for cell in grid}
    for path, lineno, cid in refs:
        if machine is not None and cid.split("/", 1)[0] != machine:
            continue
        if cid not in ids:
            problems.append(f"{path}:{lineno}: Cells comment references unknown cell id {cid}")
    return problems


def load_credits(path):
    """Return the entries of a credits file: a list of mappings, each with
    a machine, a row's state and event, a coverage kind and its cases."""
    import yaml

    with open(path) as fh:
        doc = yaml.safe_load(fh) or {}
    rows = doc.get("credits") if isinstance(doc, dict) else None
    if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
        raise ValueError(f"{path}: expected a list of mappings under the key credits")
    return rows


def check_credits(credits, machine, funcs, scenarios=(), where="credits file"):
    """Return the violations of the credits that name the machine's rows:
    a unit entry that is no Go test, a replay entry that is no scenario."""
    problems = []
    scenarios = set(scenarios)
    for number, credit in enumerate(credits, start=1):
        if credit.get("machine") != machine:
            continue
        row = f"{where}: credit {number} ({machine} {credit.get('state')}/{credit.get('event')})"
        names = credit.get("cases") or []
        if credit.get("kind") == "unit":
            problems += [
                f"{row}: coverage.unit names {name}, which is no Go test function under {_roots()}"
                for name in names if unit_func(str(name)) not in funcs
            ]
        elif credit.get("kind") == "replay":
            problems += [
                f"{row}: coverage.replay names {name}, "
                f"which is no scenario under {' or '.join(REPLAY_SCENARIO_DIRS)}"
                for name in names if name not in scenarios
            ]
    return problems


def report(grid):
    """Summarize decided-cell coverage per machine.

    An n/a cell describes a key that cannot occur, so it is left out: there
    is nothing for a test to exercise, and counting it as a gap would make
    the backlog unreachable.
    """
    out = {}
    for cell in grid:
        if cell.get("status") != DECIDED or cell.get("outcome") == NA:
            continue
        machine = cell["id"].split("/", 1)[0]
        bucket = out.setdefault(machine, {"covered": 0, "uncovered": []})
        coverage = cell.get("coverage") or {}
        if any(coverage.get(kind) for kind in COVERAGE_KINDS):
            bucket["covered"] += 1
        else:
            bucket["uncovered"].append(cell["id"])
    return out


def load_envelope(path):
    with open(path) as fh:
        return json.load(fh)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--grid", required=True, help="grid JSON from rolloutspec-grid")
    parser.add_argument("--repo", required=True, help="repository root to scan for Go tests")
    parser.add_argument("--credits", help="a file of coverage entries kept outside the tables")
    args = parser.parse_args(argv)

    envelope = load_envelope(args.grid)
    grid = envelope["grid"]
    funcs = go_test_funcs(args.repo)
    scenarios = replay_scenarios(args.repo)
    problems = check(
        grid,
        funcs,
        comment_refs(args.repo, CELLS_COMMENT),
        scenarios,
        envelope.get("machine"),
    )
    if args.credits:
        problems += check_credits(load_credits(args.credits), envelope.get("machine"), funcs, scenarios, args.credits)
    transitions = envelope.get("transitions") or []
    if has_adapter_lane(transitions):
        planned_states = [s["id"] for s in envelope.get("states") or [] if s.get("planned")]
        cited_arrows = comment_refs(args.repo, ARROWS_COMMENT)
        problems += check_arrows(transitions, cited_arrows, planned_states)

    for machine, counts in sorted(report(grid).items()):
        total = counts["covered"] + len(counts["uncovered"])
        print(
            f"{machine}: {total} decided cells, {counts['covered']} with coverage, "
            f"{len(counts['uncovered'])} without"
        )
        for cid in counts["uncovered"]:
            print(f"  uncovered: {cid}")

    for p in problems:
        print(p, file=sys.stderr)
    if problems:
        print(f"{len(problems)} coverage mismatch(es)", file=sys.stderr)
        return 1
    print("cell coverage names, Cells comments and adapter-lane Arrows comments resolve")
    return 0


if __name__ == "__main__":
    sys.exit(main())
