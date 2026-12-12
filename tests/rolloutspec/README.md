# Rollout behavior lock

This directory records how OME rolls out a change, step by step.
A test fails when a code change makes the rollout behave differently.

Here is one example.
A service runs 12 prefill pods and 8 decode pods, and an operator pushes a new version.
A scenario file scripts that push: the new spec arrives, each new pod turns ready, each old pod leaves.
A test replays the scenario against the controller's own code and an in-memory API client.
It compares every write the controller made with a recorded file, byte for byte.
Suppose a code change makes the controller delete an old pod one step earlier.
The recorded file no longer matches and the test fails.
The author then fixes the code, or records the new behavior and explains it in the pull request.

No cluster is needed. Every test here runs with `go test` on a laptop.

## Words used here

- A **scenario** is one YAML file that scripts a rollout step by step. The tests also call it a **walk**.
- A **golden** is the recorded result of one scenario: every write the controller made, in order.
- A **lane** is one set of scenarios with the code that replays them. There are two lanes.
- A **machine** is one state machine of the rollout engine. There are five: `instance`, `run`, `coordination`, `canary` and `revision`.
- A **cell** is one row of a machine's table. It says what the controller must do when one event arrives in one state.

## What is here

| Path | What it holds |
|---|---|
| `machines/` | The tables of the five machines, one folder per machine. |
| `replay/` | The Instance lane. It replays the Instances and pods of one InferenceReplica against the workload controller. |
| `isvcreplay/` | The service lane. It replays a whole InferenceService, with all of its components, against the rollout pass of the service controller. |
| `gangplacement/` | A model of where a scheduler can place the pods of a rebuilt gang, with its recorded results. |
| `actionrecord/`, `actioncompare/` | A record of the actions taken against a serving workload, and a comparison of two such records. |
| Go files in this directory | The loader of the tables, the checks on them, and the helpers that both lanes share. |

Each lane keeps its scenarios under `scenarios/` and their goldens under `golden/`.
The README of each lane lists its tests and its other recorded files.
The tools that render a machine's table for review live in `hack/rolloutspec/`.

## Running the tests

Run every command from the repository root.

Check the tables and the shared helpers:

```sh
go test ./tests/rolloutspec/ -count=1 -timeout 30m
```

Replay one part in forty of the scenarios of both lanes.
The variable `ROLLOUT_LOCK_SCENARIO_SHARD=k/n` selects part `k` of `n`.

```sh
ROLLOUT_LOCK_SCENARIO_SHARD=1/40 go test ./tests/rolloutspec/replay ./tests/rolloutspec/isvcreplay \
  -run '^(TestReplayMatchesGolden|TestReplayIsDeterministic)$' -count=1 -timeout 60m
```

Run everything. Both lanes replay every scenario, which takes more than an hour:

```sh
go test ./tests/rolloutspec/... -count=1 -timeout 120m
```

Render one machine's table and check it against the tests that cover it:

```sh
make rolloutspec-check MACHINE=instance
```

## When a golden no longer matches

Read the difference first. It shows the step where the controller's writes changed.
If the new behavior is a bug, fix the code and leave the golden alone.
If the new behavior is intended, record it again and say why in the pull request:

```sh
go test ./tests/rolloutspec/replay/... -run TestReplayMatchesGolden -update
go test ./tests/rolloutspec/isvcreplay/... -run TestReplayMatchesGolden -update
```

Other recorded files have their own flags. The README of each lane names them.
