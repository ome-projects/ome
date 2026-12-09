# Rollout state-machine review tooling

Renders one rollout state machine from `tests/rolloutspec/machines/`
for human review. The tables under `rolloutspec` are the source of truth; everything
here is a projection of them. `tests/rolloutspec/README.md` defines the words used
here: machine, cell, lane, scenario and golden.

## Render

    make rolloutspec-render MACHINE=instance

Writes four files under `out/` (git-ignored):

| File | What it is |
|---|---|
| `<machine>.grid.json` | The expanded (state × event × variant × window × transition) grid plus the declared states, events, and transitions. Produced by `cmd/rolloutspec-grid --format json`. |
| `<machine>.mmd` | A Mermaid `stateDiagram-v2` of the transitions. Paste into any Mermaid renderer. |
| `<machine>.md` | A narrative document: one section per state, covering how you get there, how you leave, and everything else authored for it. Meant to be read top to bottom instead of scanned like the grid or the heatmap. Produced by `cmd/rolloutspec-grid --format markdown`. |
| `<machine>.html` | The heatmap. Open in a browser. |

The CLI can be run on its own: `go run ./hack/rolloutspec/cmd/rolloutspec-grid --machine instance --format json`.

## History sidecars

`--history <file>` (repeatable) attaches PR references to grid cells without
touching the machine tables themselves. A sidecar file looks like:

```yaml
history:
  - {state: Update/Surge, event: spec.revision, variants: [], windows: [boundary], transition: "", prs: ["#1", "#2"]}
```

An entry that states its rule in words carries a `decision: <text>` string
instead of, or alongside, `prs`. Every entry must carry at least one of the two.

An entry matches a grid cell when its `state` and `event` match exactly and its
`variants`/`windows`/`transition` selector matches (empty means "all"), the same
rule an authored cell in the machine tables uses. An entry that matches no grid
cell at all is treated as a typo and fails the render. `make rolloutspec-render`
picks up `history/<machine>.yaml` and `history/<machine>-*.yaml` next to this
README, if they exist.

`check_history.py` is the stricter pair of that check: it reads a rendered grid
JSON plus the sidecars and fails when a `review` cell has no sidecar entry, when
a sidecar entry carries neither `prs` nor a `decision` reference, or
when a sidecar entry selects only cells that are neither `review` nor `decided`
(its PRs would then never reach a reviewer, since the heatmap only shows
history on those two statuses). A `decided` cell may cite a merged PR as
provenance for its decision but is not required to.

    python3 check_history.py --grid out/instance.grid.json \
        $(for f in history/instance-*.yaml; do printf -- '--history %s ' "$f"; done)

## Test coverage

A cell and the test that proves it name each other, and `check_coverage.py`
resolves both directions against something real:

* the cell names the check, in
  `coverage: {unit: [...], cluster: [...], kind: [...], replay: [...]}`.
  A `unit` entry is a Go test function name; it must exist as `func <Name>(` in
  some `*_test.go` under `pkg/` or `tests/`. An entry of the form
  `TestFunc/subtest` names one row of a table test (the canary tables cite the
  executor's cell grid this way) and resolves through `TestFunc`. A `replay` entry is a replay
  scenario name and must exist as `tests/rolloutspec/replay/scenarios/<name>.yaml`;
  that scenario's own `cells:` list is the other half of the pair, and the
  replay suite checks those ids against the grid. `cluster` entries are names
  of tests that run on a real cluster, and `kind` entries name suite specs.
  Neither is a Go function, and neither is resolved.
* the test names the cells, in a `// Cells:` comment directly above the test
  function, ids comma-separated. An id is the grid coordinate
  `<machine>/<state>/<event>[<variant>]/<window>[@<transition>]`, exactly as the
  heatmap and the grid JSON show it. Every id cited from a `*_test.go` under
  `pkg/` whose machine prefix is the rendered machine must exist in its grid;
  ids of other machines are checked by their own render. The `// Arrows:`
  check runs for a machine that declares adapter-lane transitions.

```go
// Cells: instance/Update/Surge/pod.ready[target]/boundary@T-surge-target-ready
func TestSurgeReplacementPromotesOnTargetReady(t *testing.T) {
```

The two halves are also held to each other and to what the tests
actually drive, in Go. `TestCoverageCreditsResolve` (`tests/rolloutspec`)
reads every decided row's coverage names: a `replay` name must be a
scenario of the lane that drives the machine and that scenario must cite
one of the row's keys in its `cells:` or `arrows:`; a `kind` name must be
a `<stem>_kind_test.go` of a KIND suite. A `cluster` entry is read only when
a reader of cluster test names is registered, and it is skipped otherwise. `TestCoverageCreditsReachTheGoldens`
in each replay lane then asks the golden: some tick of the named scenario
must show a unit in the row's state as the row's event lands. The coverage
record, `tests/rolloutspec/coverage-credits.yaml`, lists per machine and
class the covering tests that fail; a failing test the record does
not list fails the gate, a listed test that resolves again must leave the
record, and the lists are rewritten only by `-update-credits` on those tests.

## Transition lanes and the `// Arrows:` tag

A transition carries a `lane`. The default, `workload`, means the replay
lane drives it and `tests/rolloutspec/replay` owns its coverage.
`lane: adapter` marks an edge whose guard reads an input only the
InferenceReplica adapter produces — the owner teardown deadline, the
published pod counters, the `spec.resetInstances` requests — and states that
input in `why`. No replay scenario can reach one, so it is covered by a Go
test that names it in an `// Arrows:` comment above the test function,
ids comma-separated, in the same place a `// Cells:` comment goes:

```go
// Arrows: T-migratetarget-promote, T-migrate-complete
func TestReconcile_GangMigrationCompletesAfterSourcePlanRelease(t *testing.T) {
```

`check_coverage.py` gates both directions: every adapter-lane transition
must be named by at least one test, every cited id must be a declared
transition, and a workload-lane arrow may not be cited at all.

## Test layout

`check_test_layout.py` checks Go packages with production files under
`pkg/`, `cmd/`, `internal/` and `scheduler/`. It skips test-only packages
and Go fixtures under `testdata/`.

**Keep tests for one production file together.** Tests for `pairing.go`
belong in `pairing_test.go`. A new `pairing_drain_test.go` fails unless
the same package has a production file named `pairing_drain.go`.
When tests need both the internal and external Go packages, the external
half can live in `pairing_external_test.go` in `package x_test`.

Shared fixtures live in `helpers_test.go`, with `helpers_external_test.go`
for the external package. Each package can also keep `harness_<name>_test.go`,
`export_test.go` and the file that declares `TestMain`.

`test-layout-baseline.txt` lists existing extra files by their full
repository paths. The check reports each new extra file. It also reports a
listed path when the file disappears or meets the rule. Run
`python3 hack/rolloutspec/check_test_layout.py --update-baseline` from the
repository root to remove those entries. New extra files still fail.
CI also compares the list with the pull request's target branch.
Run the checker with `--base <ref>` to check a committed change locally.

The workload engine (`pkg/controller/v1beta1/workload/`) and its adapter
(`pkg/controller/v1beta1/inferencereplica/`) also check for missing tests.
Each production file declaring a function needs its own matching test file.

**Rows are written in one place.** A row-mutation closure —
`func(s *InstanceStatus) bool`, the callback the status adapter applies —
may be declared only in `workload/status`. Every other package decides and
calls a named row write. The check is an allow-list of writers per tree, not of
readers, so a package added later is checked by default. The adapter's
allow-list is empty: it persists whole objects through its own status
writer (`status_writer.go`, which is not a row writer) and applies the
engine's row writes to rows, so a row-mutation closure anywhere under it is a
violation. Declaring the callback's *type* (`types/input.go`) or taking it
as a parameter (the replay store, the adapter's `convert.go` seams) is not
authoring one, and a closure that does not name its parameter cannot write
the row.

    python3 check_test_layout.py --repo .

`make rollout-behavior-lock` runs the checker through `make rolloutspec-check`
before running the lock's Go tests. CI runs the same check on pull requests.

Both grid checks run together against a rendered grid:

    make rolloutspec-check MACHINE=instance

CI runs them ahead of the lock's test packages, and it splits a slow
package's tests into shares. The whole lock in one process is:

    make rollout-behavior-lock MACHINE=instance

A name or id that does not resolve fails the target. The third output is a
report, not a gate: per machine, how many decided cells carry coverage and
which ones do not (n/a cells are left out — there is nothing to exercise).
That gap becomes an error only once a machine sets `frozen: true`, which the
`rolloutspec` validator enforces cell by cell.

## Machine invariants

`machine.yaml` may declare the machine-wide properties its cells cite:

```yaml
invariants:
  - id: surge.le.budget
    statement: the number of surge pods never exceeds the configured surge budget
```

A cell cites one by id in `invariants: [surge.le.budget]` instead of restating
it. Once a machine declares at least one, every id its cells cite must be
declared; a machine that has not written its list yet keeps validating with the
free-form ids already in its cells. The reader's view renders the list as a
table after the states overview.

## Reading the heatmap

One table per window. Rows are states in their declared order; in the `boundary`
and `after` tables a state with several outgoing transitions has one sub-row per
transition id. Columns are events, one per variant (`pod.ready[target]`).

Cell color is the outcome: green `transition`, grey `ignore`, amber `defer`,
purple `reject`, red `escalate`, white `·` for `n/a`, bright yellow `DECIDE`.
A black cell means either the grid has no entry for that coordinate (which the
well-formedness test should have rejected) or the cell's outcome isn't one the
renderer recognizes.

Cell border is the status: hatched = `review` (the bugfix history touched it;
confirm or change it), dashed = `current` (what the code does, unconfirmed),
solid = `decided` (an owner chose it). Hover a cell for its id, target state,
transition, note, reason, guard, invariants, placement, and history. An empty
placement (synthesized cells carry none) shows as `—`.

The state and transition-sub-row columns stay fixed while you scroll a wide
table horizontally; a thicker top border marks the first row of each new
state's block. If a render reports that grid entries fall outside every
state/column/window coordinate, that's a coordinate bug in the source
machine tables, not a rendering choice — it exits non-zero rather than
silently dropping the cell.

The counts above each table are the review backlog for that window. A machine is
frozen when `DECIDE` is zero everywhere and every `review` has become `decided`.

## Held readings

A reading is one rule that a test checks on the steps of a scenario, for example
"a rollout run that closed stays closed". Each lane lists, per scenario, the
test that holds each reading.

Each probe says in Go what it holds, beside its assertion. `declareHeld`
names the reading, the test, the asserting function, the walks (read from
the probe's own rows) and a control. The control gives a helper of the
assertion one broken picture, for example a walk replayed with one side's
pods removed. `TestHeldReadingsFile` in each lane runs every control and
fails when a helper accepts the broken picture. Two commands write the
declarations into each lane's `held-readings.tsv`:

    go test ./tests/rolloutspec/replay/ -run '^TestHeldReadingsFile$' -update-held-readings
    go test ./tests/rolloutspec/isvcreplay/ -run '^TestHeldReadingsFile$' -update-held-readings

A line of the file proves less than it says. The control proves that the
helper it calls refuses one broken picture. The `counted` word, the walk
list, the row's number and the call from the probe to the named function
are the declaration's word. No test checks them, so a reviewer reads them
whenever a declaration is added or changed.

For readings N, P and T the service lane's file has one line per walk.
The two-sides readings count the three from the pods on every tick, and
`two_sides_ratio_walks.tsv` says what they see on each walk. Where they
write the line of a walk, the lane leaves that walk out of every other
declaration of the same reading. `TestHeldReadingsFile` fails on a walk
with two lines for one of the three.

The walks file gives a walk and reading one of seven words. `every-tick`
and `every-tick-to-tolerance` hold the reading, and `named-not-held`
names a finding. These three become lines of the lane's file, each
under the limit of its walk. The other four say why the reading holds
nothing on the walk. `between-batches`: the walk lands a whole step in
one event. `aside-after-own-fault`: the walk stages a fault of its own.
`part-of-the-roll`: the reading read only some ticks of the roll.
`one-tick-past-tolerance`: the new version stood past the tolerance on
one tick. A walk with one of these four keeps the line another probe
declares for the reading.

Other tools read each lane's saved file. If a test checks one more walk,
`TestHeldReadingsFile` fails until the new row appears there. It also
reports a row that the tests have stopped checking. Run the command above
for the affected lane, review the rows it changed and commit the file.

## Tests

    go test ./hack/rolloutspec/... -v
    python3 -m unittest discover -s hack/rolloutspec -p '*_test.py'
