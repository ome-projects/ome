package isvcreplay_test

import (
	"context"
	"fmt"
	"maps"
	"os"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay/podimage"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// Each member has a live pod ceiling and a serving pod minimum. A gang also needs its routed leader.
type memberBudget struct {
	ceiling int32
	minimum int32
}

type memberBudgets map[v1beta1.ComponentType]memberBudget

// serviceBudget is one scenario with the bounds read off its golden for
// each member the probe reads.
type serviceBudget struct {
	name    string
	members memberBudgets
}

// Each row names the components whose pod counts the test checks on every tick.
var serviceBudgetScenarios = []serviceBudget{
	{"eight-engines-canary-every-status-write-refused-once-until-stable", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-canary-status-write-refused-once-as-the-second-pause-ends", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"no-group-settled-service-resync-writes-nothing", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}}},
	{"canary-removed-after-a-rollback-releases-the-rollback-target", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	// One member of a group changed alone: the changed member peaks one
	// Instance over its count and never serves fewer than its count; every
	// member that keeps its template holds its count on both sides. The two
	// walks that move a whole member in one step peak at twice its count.
	{"prefill-decode-rolling-engine-only-change-router-in-the-group", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {7, 6}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-rolling-decoder-only-change-routers-outside", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 6}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-ratio-engine-only-change-router-in-the-group", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {7, 6}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-ratio-decoder-only-change", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 6}, v1beta1.DecoderComponent: {3, 2}}},
	{"prefill-decode-surge-twelve-eight-decoder-only-change", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {12, 12}, v1beta1.DecoderComponent: {9, 8}}},
	{"prefill-decode-ratio-router-in-the-group-changed-alone", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {3, 2}}},
	{"prefill-decode-bluegreen-engine-only-change", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {7, 6}, v1beta1.DecoderComponent: {2, 2}}},
	{"prefill-decode-bluegreen-decoder-only-change-router-in-the-group", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 6}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-bluegreen-router-in-the-group-changed-alone", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 6}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {3, 2}}},
	{"sequential-chain-first-member-changed-alone", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {7, 6}, v1beta1.DecoderComponent: {2, 2}}},
	{"sequential-chain-later-member-changed-alone", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}, v1beta1.DecoderComponent: {5, 4}}},
	{"sequential-chain-last-member-router-changed-alone", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 6}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {3, 2}}},
	{"prefill-decode-rolling-engine-then-decoder-changed-in-turn", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {7, 6}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-rolling-decoder-changed-while-the-engine-rolls", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {7, 6}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-rolling-engine-only-change-beside-a-decoder-scale-up", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {7, 6}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-rolling-engine-only-change", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 4}, v1beta1.DecoderComponent: {4, 4}}},
	{"prefill-decode-four-four-rolling-decoder-only-change-router-in-the-group", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}, v1beta1.DecoderComponent: {5, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-ratio-engine-only-change", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {4, 4}}},
	{"prefill-decode-four-four-ratio-engine-only-change-router-in-the-group", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-ratio-decoder-only-change", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}, v1beta1.DecoderComponent: {5, 4}}},
	{"prefill-decode-four-four-bluegreen-engine-only-change", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {4, 4}}},
	{"prefill-decode-four-four-bluegreen-engine-only-change-router-in-the-group", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-bluegreen-decoder-only-change", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 4}, v1beta1.DecoderComponent: {5, 4}}},
	{"sequential-chain-four-four-first-member-changed-alone", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {4, 4}}},
	{"sequential-chain-six-two-later-member-changed-alone", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 6}, v1beta1.DecoderComponent: {3, 2}}},
	{"prefill-decode-six-two-rolling-engine-only-change", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {12, 6}, v1beta1.DecoderComponent: {2, 2}}},
	// A rollback or a resume asked on a settled service with no canary in
	// flight, then a two-step canary on 2:2 and on an engine of two: every
	// side keeps its count of two throughout, no pod beyond it. The three
	// pushes of 2:2 beside two routers surge one Instance per side, so each
	// side peaks one over its count and never serves fewer; the routers,
	// outside the push, hold their two.
	{"prefill-decode-idle-rollback-ignored-then-two-step-canary-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}, v1beta1.DecoderComponent: {2, 2}}},
	{"prefill-decode-idle-resume-rejected-then-two-step-canary-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}, v1beta1.DecoderComponent: {2, 2}}},
	{"engine-idle-rollback-ignored-then-two-step-canary-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"prefill-decode-two-two-rolling-group-surge-one-at-a-time-beside-two-routers", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-bluegreen-group-surge-one-at-a-time-beside-two-routers", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-pushed-together-with-no-group-beside-two-routers", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	// The canary gate and stop walks: a breach, a lost source or a stop at
	// each step of a canary. The canary replaces its Instances in place, so
	// every member peaks at its count and never serves fewer.
	{"eight-engines-canary-breach-gate-one-recovers-under-the-limit", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-canary-breach-gate-one-rolls-back", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-canary-breach-gate-three-recovers-under-the-limit", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-canary-breach-gate-three-rolls-back", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-canary-breach-gate-two-recovers-under-the-limit", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-canary-breach-gate-two-rolls-back", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-canary-source-lost-gate-one-resumes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-canary-source-lost-gate-one-stalls-and-holds", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-canary-source-lost-gate-one-stalls-and-rolls-back", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-canary-source-lost-gate-three-resumes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-canary-source-lost-gate-three-stalls-and-holds", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-canary-source-lost-gate-three-stalls-and-rolls-back", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-canary-source-lost-gate-two-resumes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-canary-source-lost-gate-two-stalls-and-holds", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-canary-source-lost-gate-two-stalls-and-rolls-back", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-canary-staging-full-capacity-at-zero-traffic-then-shifting-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-canary-stopped-at-the-ready-timeout-pushed-to-an-image-that-pulls-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-canary-stopped-at-the-ready-timeout-rolled-back-by-the-operator", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-canary-whose-image-cannot-be-pulled-stops-at-the-ready-timeout", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-four-step-canary-from-a-policy-pushed-again-while-serving-its-first-step-retargets-and-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-four-step-canary-from-a-policy-pushed-again-while-staging-retargets-and-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-four-step-canary-pushed-again-while-serving-its-first-step-retargets-and-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-four-step-canary-pushed-again-while-staging-retargets-and-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-four-step-metric-gated-canary-pushed-again-while-serving-its-first-step-retargets-and-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-four-step-metric-gated-canary-pushed-again-while-staging-retargets-and-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-idle-service-rollback-is-refused-and-the-next-canary-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-manual-canary-half-then-full-promoted-and-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-manual-canary-promote-naming-the-stable-revision-is-left-in-place", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-manual-canary-pushed-again-while-serving-then-rolled-back-to-the-original-stable", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-manual-canary-rolled-back-from-its-first-split", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-stall-rollback-canary-source-lost-gate-one-resumes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-stall-rollback-canary-source-lost-gate-three-resumes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-stall-rollback-canary-source-lost-gate-two-resumes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-three-step-manual-canary-promoted-twice-and-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-three-step-timed-canary-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-timed-canary-half-then-full-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-engines-timed-canary-promoted-inside-its-wait-advances-at-once", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}}},
	{"eight-prefill-eight-decode-canary-breach-gate-one-recovers-under-the-limit", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-prefill-eight-decode-canary-breach-gate-one-rolls-back", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-prefill-eight-decode-canary-breach-gate-three-recovers-under-the-limit", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-prefill-eight-decode-canary-breach-gate-three-rolls-back", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-prefill-eight-decode-canary-breach-gate-two-recovers-under-the-limit", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-prefill-eight-decode-canary-breach-gate-two-rolls-back", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-prefill-eight-decode-canary-source-lost-gate-one-resumes", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-prefill-eight-decode-canary-source-lost-gate-one-stalls-and-holds", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-prefill-eight-decode-canary-source-lost-gate-one-stalls-and-rolls-back", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-prefill-eight-decode-canary-source-lost-gate-three-resumes", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-prefill-eight-decode-canary-source-lost-gate-three-stalls-and-holds", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-prefill-eight-decode-canary-source-lost-gate-three-stalls-and-rolls-back", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-prefill-eight-decode-canary-source-lost-gate-two-resumes", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-prefill-eight-decode-canary-source-lost-gate-two-stalls-and-holds", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-prefill-eight-decode-canary-source-lost-gate-two-stalls-and-rolls-back", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-prefill-eight-decode-stall-rollback-canary-source-lost-gate-one-resumes", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-prefill-eight-decode-stall-rollback-canary-source-lost-gate-three-resumes", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-prefill-eight-decode-stall-rollback-canary-source-lost-gate-two-resumes", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-routed-engines-canary-breach-gate-one-recovers-under-the-limit", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-routed-engines-canary-breach-gate-one-rolls-back", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-routed-engines-canary-breach-gate-three-recovers-under-the-limit", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-routed-engines-canary-breach-gate-three-rolls-back", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-routed-engines-canary-breach-gate-two-recovers-under-the-limit", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-routed-engines-canary-breach-gate-two-rolls-back", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-routed-engines-canary-source-lost-gate-one-resumes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-routed-engines-canary-source-lost-gate-one-stalls-and-holds", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-routed-engines-canary-source-lost-gate-one-stalls-and-rolls-back", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-routed-engines-canary-source-lost-gate-three-resumes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-routed-engines-canary-source-lost-gate-three-stalls-and-holds", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-routed-engines-canary-source-lost-gate-three-stalls-and-rolls-back", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-routed-engines-canary-source-lost-gate-two-resumes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-routed-engines-canary-source-lost-gate-two-stalls-and-holds", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-routed-engines-canary-source-lost-gate-two-stalls-and-rolls-back", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-routed-engines-stall-rollback-canary-source-lost-gate-one-resumes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-routed-engines-stall-rollback-canary-source-lost-gate-three-resumes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"eight-routed-engines-stall-rollback-canary-source-lost-gate-two-resumes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-behind-two-routers-manual-canary-promoted-and-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {4, 4}, v1beta1.EngineComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-behind-two-routers-timed-canary-leaves-the-routers-idle", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {4, 4}, v1beta1.EngineComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-two-timed-canary-engine-scaled-up-while-serving-keeps-the-step", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {2, 2}, v1beta1.EngineComponent: {8, 4}}},
	{"prefill-decode-router-eight-eight-two-canary-analysis-step-fails-its-only-check-and-rolls-back", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-eight-eight-two-canary-analysis-step-passes-and-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-eight-eight-two-canary-analysis-step-reads-no-answer-past-the-ready-timeout", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-eight-eight-two-canary-analysis-step-rolled-back-by-the-operator", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-eight-eight-two-canary-whose-only-step-is-metric-gated-at-full-traffic-fails-and-rolls-back", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-eight-eight-two-decoder-only-push-walks-the-unit-canary", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-eight-eight-two-decoder-pushed-to-an-image-that-cannot-be-pulled-stops-at-the-ready-timeout", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-eight-eight-two-engine-only-push-walks-the-unit-canary", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-eight-eight-two-four-step-canary-pushed-again-while-serving-its-first-step-retargets-and-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-eight-eight-two-four-step-canary-pushed-again-while-staging-retargets-and-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-eight-eight-two-four-step-metric-gated-canary-pushed-again-while-serving-its-first-step-retargets-and-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-eight-eight-two-four-step-metric-gated-canary-pushed-again-while-staging-retargets-and-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-eight-eight-two-manual-canary-half-then-full-promoted-and-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-eight-eight-two-manual-canary-pushed-again-while-serving-then-rolled-back-with-lingering-pods", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-eight-eight-two-manual-canary-rolled-back-from-its-first-split", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-eight-eight-two-three-step-canary-analysis-fails-at-its-first-step-and-rolls-back", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-eight-eight-two-three-step-canary-analysis-gates-pass-and-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-eight-eight-two-three-step-timed-canary-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-eight-eight-two-timed-canary-half-then-full-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-eight-eight-two-timed-canary-paused-past-its-wait-advances-when-the-pause-is-removed", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {8, 8}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-four-four-two-canary-analysis-step-fails-and-rolls-every-member-back", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {4, 4}, v1beta1.EngineComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-twelve-twelve-two-canary-analysis-step-fails-its-only-check-and-rolls-back", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {12, 12}, v1beta1.EngineComponent: {12, 12}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-two-two-two-decoder-canary-pushed-again-while-serving-retargets-and-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {2, 2}, v1beta1.EngineComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-router-two-two-two-router-canary-never-ready-stops-the-unit-at-the-ready-timeout", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {2, 2}, v1beta1.EngineComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-canary-stopped-with-the-decoder-never-ready-decoder-scaled-up-stays-stopped", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {4, 2}, v1beta1.EngineComponent: {2, 2}}},
	{"prefill-decode-two-two-canary-stopped-with-the-decoder-never-ready-rolled-back-by-the-operator", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {2, 2}, v1beta1.EngineComponent: {2, 2}}},
	{"prefill-decode-two-two-completed-canary-decoder-scaled-up-grows-on-the-promoted-revision", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {4, 2}, v1beta1.EngineComponent: {2, 2}}},
	{"prefill-decode-two-two-decoder-canary-never-ready-stops-the-unit-at-the-ready-timeout", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {2, 2}, v1beta1.EngineComponent: {2, 2}}},
	{"prefill-decode-two-two-decoder-scaled-up-while-idle-starts-the-canary-on-the-new-fleet", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {4, 2}, v1beta1.EngineComponent: {2, 2}}},
	{"prefill-decode-two-two-manual-canary-decoder-scaled-up-while-rolling-back-grows-on-the-stable-revision", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {4, 2}, v1beta1.EngineComponent: {2, 2}}},
	{"prefill-decode-two-two-rolled-back-canary-decoder-scaled-up-grows-on-the-stable-revision", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {4, 2}, v1beta1.EngineComponent: {2, 2}}},
	{"prefill-decode-two-two-three-step-timed-canary-decoder-scaled-up-at-the-pre-step-hold-keeps-the-hold", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {4, 2}, v1beta1.EngineComponent: {2, 2}}},
	{"prefill-decode-two-two-timed-canary-decoder-scaled-up-during-the-drain-window-releases-at-the-new-count", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {4, 2}, v1beta1.EngineComponent: {2, 2}}},
	{"prefill-decode-two-two-timed-canary-decoder-scaled-up-while-serving-keeps-the-step", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {4, 2}, v1beta1.EngineComponent: {2, 2}}},
	{"prefill-decode-two-two-timed-canary-pushed-again-while-rolling-back-re-enters-both-members", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {2, 2}, v1beta1.EngineComponent: {2, 2}}},
	{"router-pushed-after-the-engine-canary-settled-leaves-the-engine-unit-idle", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"six-engines-behind-two-routers-timed-canary-leaves-the-routers-idle", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {6, 6}, v1beta1.RouterComponent: {2, 2}}},
	{"sixteen-engines-canary-analysis-step-fails-its-only-check-and-rolls-back", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {16, 16}}},
	{"sixteen-engines-three-step-canary-analysis-gates-pass-and-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {16, 16}}},
	{"sixteen-prefill-eight-decode-canary-last-gate-never-answers-and-holds-the-roll", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {16, 16}}},
	{"sixteen-prefill-eight-decode-canary-stopped-at-the-last-step-holds-the-roll", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {16, 16}}},
	{"twelve-engines-canary-analysis-step-fails-its-only-check-and-rolls-back", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {12, 12}}},
	{"twelve-engines-canary-analysis-step-fails-three-checks-and-rolls-back", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {12, 12}}},
	{"twelve-engines-canary-analysis-step-passes-and-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {12, 12}}},
	{"twelve-engines-canary-analysis-step-reads-no-answer-under-a-rollback-policy-and-rolls-back", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {12, 12}}},
	{"twelve-engines-canary-analysis-step-then-a-timed-step-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {12, 12}}},
	{"twelve-engines-canary-one-failing-check-under-a-wide-limit-recovers-and-the-step-advances", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {12, 12}}},
	{"twelve-engines-canary-promoted-past-failing-checks-below-the-limit-advances", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {12, 12}}},
	{"twelve-engines-canary-staging-full-capacity-ahead-of-a-metric-gate-at-zero-traffic-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {12, 12}}},
	{"twelve-engines-canary-whose-only-step-is-metric-gated-at-full-traffic-passes-and-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {12, 12}}},
	{"twelve-prefill-eight-decode-canary-last-gate-never-answers-and-holds-the-roll", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {12, 12}}},
	{"twelve-prefill-eight-decode-canary-stopped-at-the-last-step-holds-the-roll", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {12, 12}}},
	{"twenty-four-prefill-eight-decode-canary-stopped-at-the-last-step-holds-the-roll", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {8, 8}, v1beta1.EngineComponent: {24, 24}}},
	{"two-canary-groups-engine-and-decoder-pushed-leave-the-router-group-idle", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {4, 4}, v1beta1.EngineComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"two-canary-groups-router-pushed-leaves-the-engine-group-idle", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {4, 4}, v1beta1.EngineComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"two-engines-canary-breach-gate-two-recovers-under-the-limit", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-canary-breach-gate-two-rolls-back", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-canary-group-pointed-at-a-missing-policy-holds-the-push-whole", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-canary-source-lost-gate-two-resumes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-canary-source-lost-gate-two-stalls-and-holds", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-canary-stopped-at-the-ready-timeout-group-removed-stays-stopped", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-canary-stopped-at-the-ready-timeout-paused-and-unpaused-stays-stopped", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-canary-stopped-at-the-ready-timeout-plan-edited-stays-stopped-on-the-recorded-plan", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-canary-stopped-at-the-ready-timeout-plan-reread-is-cleanup-and-the-stop-stands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-canary-stopped-at-the-ready-timeout-promote-is-left-in-place", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-canary-stopped-at-the-ready-timeout-resumed-re-enters-and-stops-again", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-canary-stopped-at-the-ready-timeout-run-lost-is-taken-over-and-the-stop-stands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-canary-stopped-at-the-ready-timeout-scaled-up-stays-stopped", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}}},
	{"two-engines-canary-whose-only-step-is-metric-gated-reads-no-answer-past-the-ready-timeout", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-canary-whose-only-step-is-metric-gated-reads-no-answer-past-the-ready-timeout-under-rollback-on-stall", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-completed-canary-group-removed-changes-nothing", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-completed-canary-leaves-no-run-to-lose", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-completed-canary-paused-and-unpaused-stays-stable", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-completed-canary-plan-reread-opens-no-run", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-completed-canary-promote-is-left-in-place", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-completed-canary-pushed-again-opens-a-new-run-and-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-completed-canary-resume-is-consumed-without-a-re-entry", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-completed-canary-rollback-is-refused-without-a-drain", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-completed-canary-scaled-up-grows-on-the-promoted-revision", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}}},
	{"two-engines-group-removed-while-idle-makes-the-next-push-a-plain-rollout", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-idle-service-resume-naming-no-canary-is-refused", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-manual-canary-from-a-policy-promoted-while-staging-advances-as-soon-as-its-capacity-stands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-manual-canary-group-removed-while-rolling-back-finishes-the-drain-then-the-spec-revision-rolls-out", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-manual-canary-paused-while-rolling-back-finishes-the-drain-after-the-pause-is-removed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-manual-canary-plan-edited-while-rolling-back-keeps-the-recorded-plan", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-manual-canary-plan-reread-while-rolling-back-keeps-the-drain-to-stable", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-manual-canary-promote-while-rolling-back-is-left-in-place", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-manual-canary-promoted-while-staging-advances-as-soon-as-its-capacity-stands", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-manual-canary-resume-while-rolling-back-is-consumed-and-the-drain-finishes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-manual-canary-rolled-back-during-the-drain-window-ends-rolled-back", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-manual-canary-run-lost-while-rolling-back-is-taken-over-and-still-drains-to-stable", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-manual-canary-scaled-up-while-rolling-back-grows-on-the-stable-revision", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}}},
	{"two-engines-manual-canary-second-rollback-while-rolling-back-is-inert", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-rolled-back-canary-from-a-policy-resumed-re-enters-and-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-rolled-back-canary-paused-and-unpaused-keeps-the-hold", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-rolled-back-canary-plan-edited-keeps-the-hold", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-rolled-back-canary-plan-reread-leaves-the-hold-in-place", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-rolled-back-canary-promote-is-left-in-place", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-rolled-back-canary-pushed-again-opens-a-new-run-and-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-rolled-back-canary-resumed-re-enters-and-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-rolled-back-canary-run-lost-before-the-close-opens-nothing", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-rolled-back-canary-scaled-up-grows-on-the-stable-revision", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}}},
	{"two-engines-rolled-back-canary-second-rollback-is-inert", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-scaled-to-four-while-idle-start-the-canary-on-the-new-fleet", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}}},
	{"two-engines-three-step-timed-canary-group-removed-at-the-pre-step-hold-keeps-the-hold-until-a-promote", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-three-step-timed-canary-paused-at-the-pre-step-hold-keeps-the-hold-until-a-promote", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-three-step-timed-canary-plan-edited-at-the-pre-step-hold-keeps-the-recorded-plan", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-three-step-timed-canary-plan-reread-again-at-the-pre-step-hold-keeps-the-hold", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-three-step-timed-canary-plan-reread-that-raises-exposure-holds-until-a-promote", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-three-step-timed-canary-pushed-again-at-the-pre-step-hold-retargets-and-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-three-step-timed-canary-resume-at-the-pre-step-hold-is-consumed-and-the-hold-stays", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-three-step-timed-canary-rolled-back-from-the-pre-step-hold", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-three-step-timed-canary-run-lost-at-the-pre-step-hold-is-taken-over-and-the-hold-stays", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-three-step-timed-canary-scaled-up-at-the-pre-step-hold-keeps-the-hold", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}}},
	{"two-engines-timed-canary-from-a-policy-paused-while-staging-holds-at-the-capacity-gate", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-timed-canary-group-removed-during-the-drain-window-finishes-and-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-timed-canary-group-removed-while-serving-keeps-stepping-on-the-recorded-plan", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-timed-canary-group-removed-while-staging-keeps-stepping-on-the-recorded-plan", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-timed-canary-paused-during-the-drain-window-releases-after-the-pause-is-removed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-timed-canary-paused-while-staging-holds-at-the-capacity-gate", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-timed-canary-plan-edited-during-the-drain-window-keeps-the-recorded-plan", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-timed-canary-plan-edited-while-idle-is-recorded-by-the-next-run", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-timed-canary-plan-edited-while-serving-keeps-the-recorded-plan", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-timed-canary-plan-edited-while-staging-keeps-the-recorded-plan", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-timed-canary-plan-reread-with-nothing-changed-during-the-drain-window-keeps-full-traffic", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-timed-canary-plan-reread-with-nothing-changed-while-serving-keeps-the-step", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-timed-canary-plan-reread-with-nothing-changed-while-staging-keeps-the-step", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-timed-canary-promoted-during-the-drain-window-releases-when-the-window-elapses", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-timed-canary-pushed-again-during-the-drain-window-retargets-and-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-timed-canary-pushed-again-while-rolling-back-re-enters-toward-the-new-target", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-timed-canary-pushed-again-while-staging-retargets-and-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-timed-canary-pushed-under-a-pause-starts-when-the-pause-is-removed", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-timed-canary-pushed-with-a-plan-reread-on-the-service-consumes-it-at-the-open", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-timed-canary-pushed-with-a-stale-promote-on-the-service-waits-out-its-first-step", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-timed-canary-resume-during-the-drain-window-is-consumed-without-effect", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-timed-canary-resume-while-serving-is-consumed-without-effect", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-timed-canary-resume-while-staging-is-consumed-without-effect", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-timed-canary-rolled-back-while-staging-ends-rolled-back", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-timed-canary-run-lost-during-the-drain-window-is-taken-over-in-place", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-timed-canary-run-lost-while-serving-is-taken-over-in-place", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-timed-canary-run-lost-while-staging-is-taken-over-in-place", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-timed-canary-scaled-down-to-one-while-serving-recomputes-the-step", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}}},
	{"two-engines-timed-canary-scaled-down-to-one-while-staging-recomputes-the-step", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}}},
	{"two-engines-timed-canary-scaled-up-to-four-during-the-drain-window-releases-at-the-new-count", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}}},
	{"two-engines-timed-canary-scaled-up-to-four-while-serving-keeps-the-step-and-its-weight", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}}},
	{"two-engines-timed-canary-scaled-up-to-four-while-staging-recomputes-the-step", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}}},
	{"two-engines-timed-canary-whose-final-step-is-timed-holds-then-completes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-engines-timed-canary-with-a-drain-window-releases-when-the-window-elapses", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}}},
	{"two-prefill-two-decode-canary-breach-gate-two-recovers-under-the-limit", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {2, 2}, v1beta1.EngineComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-prefill-two-decode-canary-breach-gate-two-rolls-back", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {2, 2}, v1beta1.EngineComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-prefill-two-decode-canary-source-lost-gate-two-resumes", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {2, 2}, v1beta1.EngineComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-prefill-two-decode-canary-source-lost-gate-two-stalls-and-holds", map[v1beta1.ComponentType]memberBudget{v1beta1.DecoderComponent: {2, 2}, v1beta1.EngineComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-routed-engines-canary-breach-gate-two-recovers-under-the-limit", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-routed-engines-canary-breach-gate-two-rolls-back", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-routed-engines-canary-source-lost-gate-two-resumes", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"two-routed-engines-canary-source-lost-gate-two-stalls-and-holds", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	// The engine scaled on a settled service: the engine peaks at its new
	// count on a scale-up and never serves fewer than its old count, or
	// holds its old count and never serves fewer than its new count on a
	// scale-down; every other member holds its count on both sides, a
	// broken sibling's row included, whose pod the stand-in keeps serving.
	{"engine-four-behind-two-routers-router-instance-zero-failed-engine-scaled-down-to-three", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.RouterComponent: {2, 2}}},
	{"engine-four-behind-two-routers-router-instance-zero-failed-engine-scaled-up-to-five", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"engine-two-behind-two-routers-router-instance-zero-failed-engine-scaled-down-to-one", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.RouterComponent: {2, 2}}},
	{"engine-two-behind-two-routers-router-instance-zero-failed-engine-scaled-up-to-three", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-no-group-decoder-instance-zero-failed-engine-scaled-down-to-three", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-no-group-decoder-instance-zero-failed-engine-scaled-up-to-five", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-rolling-engine-scaled-down-to-one", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 1}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-rolling-engine-scaled-down-to-three", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 3}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-rolling-engine-scaled-down-to-two", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {4, 2}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-four-four-rolling-engine-scaled-up-to-five", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {5, 4}, v1beta1.DecoderComponent: {4, 4}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-no-group-decoder-instance-zero-failed-engine-scaled-down-to-one", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-no-group-decoder-instance-zero-failed-engine-scaled-up-to-three", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-rolling-engine-scaled-down-to-one", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {2, 1}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
	{"prefill-decode-two-two-rolling-engine-scaled-up-to-three", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 2}, v1beta1.DecoderComponent: {2, 2}, v1beta1.RouterComponent: {2, 2}}},
}

var completeGangBudgetWalks = map[string]bool{}
var routedGangBudgetWalks = map[string]bool{}

// TestServiceHoldsItsCeilingAndMinimum replays each scenario with the
// observer on, holds the trace to its golden, and holds every tick to each
// read member's ceiling and, from the first tick on which every Instance
// of its count serves, to its serving minimum.
//
// With ROLLOUT_LOCK_SCENARIO_SHARD=k/n the test replays the k-th of n parts
// of serviceBudgetScenarios, dealt out by position. Every run builds the
// list in the same order, so the n parts together replay every row once.
func TestServiceHoldsItsCeilingAndMinimum(t *testing.T) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	shard := scenarioShard(t)
	for i, sc := range serviceBudgetScenarios {
		if !shard.Owns(i) {
			continue
		}
		tc, ok := byName[sc.name]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", sc.name)
		}
		t.Run(sc.name, func(t *testing.T) {
			parallelRow(t)
			stood := map[v1beta1.ComponentType]bool{}
			crashWalk := slices.Contains(crashGateWalksGenBudget, sc.name)
			var crashed *int32
			observe := func(view replay.TickView) {
				if crashWalk {
					crashed = checkBudgetCrashPeers(t, view, tc.scenario.Timeline[view.Tick-1], sc.members[v1beta1.EngineComponent], crashed)
				}
				for c, want := range sc.members {
					checkMemberBudget(t, view, c, want, stood)
					if routedGangBudgetWalks[sc.name] {
						width := tc.scenario.Initial.Service.Components[string(c)].Workers + 1
						checkRoutedGangBudget(t, view, c, want.ceiling/width, want.minimum/width)
					}
					for _, problem := range completeGangBudgetFindings(tc, view, c, want, stood[c]) {
						t.Error(problem)
					}
				}
			}
			trace, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: observe})
			if err != nil {
				t.Fatalf("run with the probe on: %v\npartial trace:\n%s", err, trace)
			}
			want, err := os.ReadFile(tc.golden)
			if err != nil {
				t.Fatalf("read golden: %v", err)
			}
			if trace != string(want) {
				t.Fatalf("the probe changed the trace of %s", sc.name)
			}
			for c := range sc.members {
				if !stood[c] {
					t.Errorf("no tick shows every %s Instance serving; the golden proves no serving minimum for it", c)
				}
			}
		})
	}
}

func completeGangBudgetFindings(tc loaded, view replay.TickView, c v1beta1.ComponentType, want memberBudget, stood bool) []string {
	if !completeGangBudgetWalks[tc.name] {
		return nil
	}
	width := 1 + tc.scenario.Initial.Service.Components[string(c)].Workers
	listed := readyRoutingUIDs(view, view.Services, view.EndpointSlices)
	routed := func(pod *corev1.Pod) bool { return listed.Has(pod.UID) }
	return rolloutspec.CheckWholeGangs(view.Tick, view.Pods[c], width, want.ceiling/width, want.minimum/width, stood, routed)
}

// checkMemberBudget reads one member on one tick: its live pods against
// the ceiling and, from the first tick on which every Instance of its
// count serves, its serving pods against the minimum. stood records, per
// member, that every Instance of the count has served.
func checkMemberBudget(t *testing.T, view replay.TickView, c v1beta1.ComponentType, want memberBudget, stood map[v1beta1.ComponentType]bool) {
	t.Helper()
	for _, finding := range memberBudgetFindings(view, c, want, stood) {
		t.Error(finding)
	}
}

// memberBudgetFindings is checkMemberBudget's reading of one member on one
// tick, returned as the sentences the check fails with.
func memberBudgetFindings(view replay.TickView, c v1beta1.ComponentType, want memberBudget, stood map[v1beta1.ComponentType]bool) []string {
	ir := view.Replicas[c]
	if ir == nil || ir.Spec.Replicas == nil {
		return nil
	}
	var findings []string
	var live, serving int32
	for _, pod := range view.Pods[c] {
		if pod.DeletionTimestamp == nil && pod.Status.Phase != corev1.PodSucceeded && pod.Status.Phase != corev1.PodFailed {
			live++
		}
		if podreadiness.ReadyAndServing(pod) {
			serving++
		}
	}
	if live > want.ceiling {
		findings = append(findings, fmt.Sprintf("tick %d: %s runs %d live pods, over its ceiling of %d", view.Tick, c, live, want.ceiling))
	}
	if desired := *ir.Spec.Replicas; serving >= desired && desired > 0 {
		stood[c] = true
	}
	if width := servicePodCount(view, c); width > 1 && stood[c] {
		minimum := (want.minimum + width - 1) / width
		if available := routedGangCount(view, c, nil); available < minimum {
			findings = append(findings, fmt.Sprintf("tick %d: %d %s Instances serve, need %d", view.Tick, available, c, minimum))
		}
	}
	if stood[c] && serving < want.minimum {
		findings = append(findings, fmt.Sprintf("tick %d: %d %s pod(s) serve, under the serving minimum of %d", view.Tick, serving, c, want.minimum))
	}
	return findings
}

func servicePodCount(view replay.TickView, c v1beta1.ComponentType) int32 {
	if view.Service != nil {
		role := v1beta1.SpecOf(&view.Service.Spec, c)
		if role != nil && role.Worker != nil && role.Worker.Size != nil {
			return 1 + int32(*role.Worker.Size)
		}
	}
	return 1
}

// A gang receives requests through its live leader in a routing Service.
func routedGangCount(view replay.TickView, c v1beta1.ComponentType, excluded *int32) int32 {
	listed := readyRoutingUIDs(view, view.Services, view.EndpointSlices)
	available := map[int32]bool{}
	for _, pod := range view.Pods[c] {
		index, ok := query.InstanceIdxFromLabels(pod)
		if ok && query.RoutedRunner(pod) && pod.DeletionTimestamp == nil && podreadiness.ReadyAndServing(pod) && (listed == nil || listed.Has(pod.UID)) {
			available[index] = true
		}
	}
	if excluded != nil {
		delete(available, *excluded)
	}
	return int32(len(available))
}

// The other Instances must keep serving even after the crashed Instance returns to rotation.
func checkBudgetCrashPeers(t *testing.T, view replay.TickView, step replay.Tick, want memberBudget, crashed *int32) *int32 {
	t.Helper()
	const engine = v1beta1.EngineComponent
	for _, event := range step.Events {
		if event.ID == podimage.Event {
			crashed = event.Args.Index
		}
	}
	width := servicePodCount(view, engine)
	minimum := (want.minimum + width - 1) / width
	if crashed == nil {
		minimum++
	}
	if have := routedGangCount(view, engine, crashed); have < minimum {
		t.Errorf("tick %d: need %d unaffected engine Instances to serve, found %d", view.Tick, minimum, have)
	}
	return crashed
}

func init() {
	declareHeld(heldReading{
		Reading: readingPairableCapacity, Probe: "TestServiceHoldsItsCeilingAndMinimum", By: "checkMemberBudget",
		Counts:  "counts Ready and serving pods against the row's minimum. Walks enrolled for gang routing also count distinct Instances with a routed serving leader.",
		Counted: rolloutspec.CountedEveryTick, Limit: rolloutspec.HeldWithoutProtocolChange,
		Walks: serviceBudgetHeldWalks, Refuses: serviceBudgetRefusesAMemberThatStopsServing,
	})
}

// serviceBudgetHeldWalks are the rows that hold a serving minimum for
// every member of their walk.
func serviceBudgetHeldWalks() []string {
	var out []string
	for _, sc := range serviceBudgetScenarios {
		if boundsEveryMember(sc.name, sc.members) {
			out = append(out, sc.name)
		}
	}
	return out
}

// serviceBudgetRefusesAMemberThatStopsServing replays a row's walk and,
// once a member has stood whole, hands the check the same tick with every
// pod of that member gone.
func serviceBudgetRefusesAMemberThatStopsServing(t *testing.T) []string {
	rows := map[string]serviceBudget{}
	for _, sc := range serviceBudgetScenarios {
		rows[sc.name] = sc
	}
	return refusedOnAWalk(serviceBudgetHeldWalks(), func(walk string) []string {
		return stoppedServingFindings(t, walk, rows[walk].members, func(view replay.TickView, stood map[v1beta1.ComponentType]bool) []string {
			var findings []string
			for c, want := range rows[walk].members {
				findings = append(findings, memberBudgetFindings(view, c, want, stood)...)
			}
			return findings
		})
	})
}

// stoppedServingFindings replays a walk and reads every tick with read.
// From the tick after a bounded member first stood whole, that member's
// pods are taken out of the view, so a read that holds a serving minimum
// has something to find.
func stoppedServingFindings(t *testing.T, walk string, bounds map[v1beta1.ComponentType]memberBudget,
	read func(view replay.TickView, stood map[v1beta1.ComponentType]bool) []string) []string {
	t.Helper()
	var findings []string
	stood := map[v1beta1.ComponentType]bool{}
	observeWalk(t, walk, func(view replay.TickView) {
		for c := range bounds {
			if stood[c] {
				view = withoutPods(view, c)
			}
		}
		findings = append(findings, read(view, stood)...)
	})
	return findings
}

func TestServiceCountsLiveGangIndexesBeforeServing(t *testing.T) {
	const engine = v1beta1.EngineComponent
	row := serviceBudgetScenariosGenGangWidthRotating[0]
	tc := scenarioNamed(t, row.name)
	view := replay.TickView{Tick: 1, Pods: map[v1beta1.ComponentType][]*corev1.Pod{}}
	for _, index := range []string{"0", "1", "2", "3"} {
		pod := &corev1.Pod{}
		pod.Labels = map[string]string{query.LabelInstanceIdx: index}
		view.Pods[engine] = append(view.Pods[engine], pod)
	}
	want := []string{"tick 1: 4 live gang indexes exceed the maximum of 3"}
	if got := completeGangBudgetFindings(tc, view, engine, row.members[engine], false); !slices.Equal(got, want) {
		t.Errorf("four partial gangs before any serves gave %v, want %v", got, want)
	}
}

func TestServiceBudgetNeedsARoutedWholeGang(t *testing.T) {
	const walk = "gen-gang-width-two-gangs-of-eight-recreate-two-step-timed-canary-run-completes"
	const engine = v1beta1.EngineComponent
	tc := scenarioNamed(t, walk)
	saw := false
	observeWalk(t, walk, func(view replay.TickView) {
		if view.Tick != 3 {
			return
		}
		saw = true
		view.Pods = maps.Clone(view.Pods)
		enginePods := view.Pods[engine]
		view.Pods[engine] = slices.DeleteFunc(slices.Clone(enginePods), func(pod *corev1.Pod) bool {
			return pod.Labels[query.LabelInstanceIdx] == "0" && pod.Labels[query.LabelRunner] == workloadtypes.RunnerWorker && pod.Labels[query.LabelPodOrdinal] == "0"
		})
		if len(enginePods) != 16 || len(view.Pods[engine]) != 15 {
			t.Fatalf("the two gangs need 16 pods before one worker leaves, got %d then %d", len(enginePods), len(view.Pods[engine]))
		}
		budget := memberBudget{ceiling: 16, minimum: 8}
		if got := completeGangBudgetFindings(tc, view, engine, budget, true); len(got) != 0 {
			t.Fatalf("gang 1 still has its routed leader and all eight pods, got %v", got)
		}
		var leader string
		for _, pod := range enginePods {
			if pod.Labels[query.LabelInstanceIdx] == "1" && query.RoutedRunner(pod) {
				leader = pod.Name
			}
		}
		view = withoutReadyRollbackEndpoint(view, leader)
		if routed := routedGangCount(view, engine, nil); leader == "" || routed != 1 {
			t.Fatalf("only gang 0 must keep a routed leader, got %d routed gangs", routed)
		}
		want := []string{"tick 3: 0 complete gangs serve, below the minimum of 1"}
		if got := completeGangBudgetFindings(tc, view, engine, budget, true); !slices.Equal(got, want) {
			t.Errorf("only the short gang has a ready endpoint, got %v, want %v", got, want)
		}
	})
	if !saw {
		t.Fatal("the walk needs both gangs before the update starts")
	}
}
