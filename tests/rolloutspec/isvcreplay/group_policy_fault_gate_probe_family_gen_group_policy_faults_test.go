// The gen-group-policy-faults family's rows of the table, written from the walks' facts.

package isvcreplay_test

import "k8s.io/apimachinery/pkg/util/intstr"

// Each row sets the rollout budgets, expected batch waits and allowed drift for one fault.
var groupPolicyFaultWalksGenGroupPolicyFaults = []groupPolicyFaultWalk{
	{
		name:   "fifteen-prefill-fifteen-decode-blue-green-group-the-manager-restarted-at-rest",
		policy: "bluegreen", op: "idle", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "fifteen-prefill-fifteen-decode-no-group-surge-ten-percent-a-stable-pod-deleted-by-hand-on-the-decode-side-while-settling",
		policy: "none", op: "push", batchHold: false,
		shape: surgeTen(0, ""),
	},
	{
		name:   "fifteen-prefill-fifteen-decode-no-group-surge-ten-percent-slow-decode-a-stable-pod-preempted-on-the-decode-side-at-the-last-batch",
		policy: "none", op: "push", batchHold: false,
		shape: surgeTen(0, ""),
	},
	{
		name:   "fifteen-prefill-fifteen-decode-ratio-group-at-five-surge-ten-percent-the-node-under-a-stable-pod-drained-on-the-decode-side-while-draining",
		policy: "ratio", op: "push", batchHold: true,
		shape: surgeTen(5, ""),
	},
	{
		name:   "fifteen-prefill-fifteen-decode-ratio-group-at-ten-surge-ten-percent-slow-decode-a-stable-pod-evicted-through-the-eviction-api-on-the-prefill-side-on-the-held-roll",
		policy: "ratio", op: "held", batchHold: true,
		shape: surgeTen(10, ""),
	},
	{
		name:   "fifteen-prefill-fifteen-decode-ratio-group-at-twenty-a-stable-pod-refused-by-its-kubelet-on-the-decode-side-at-rest",
		policy: "ratio", op: "idle", batchHold: false,
		shape: recreateTen(20, ""),
	},
	{
		name:   "fifteen-prefill-fifteen-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-the-node-under-a-stable-pod-deleted-on-the-prefill-side-at-the-first-new-pod",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(20, ""),
	},
	{
		name:   "fifteen-prefill-fifteen-decode-rolling-group-surge-ten-percent-slow-decode-the-kubelet-under-a-stable-pod-stopped-on-the-decode-side-while-settling",
		policy: "rolling", op: "push", batchHold: true,
		shape: surgeTen(0, ""),
	},
	{
		name:   "fifteen-prefill-fifteen-decode-sequential-chain-recreate-ten-percent-a-stable-pod-crashing-on-the-prefill-side-while-settling",
		policy: "sequential", op: "push", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "sixteen-prefill-eight-decode-blue-green-group-surge-ten-percent-a-stable-pod-deleted-by-hand-on-the-decode-side-while-draining",
		policy: "bluegreen", op: "push", batchHold: false,
		shape: surgeTen(0, ""),
	},
	{
		name:   "sixteen-prefill-eight-decode-blue-green-group-surge-ten-percent-slow-decode-the-kubelet-under-a-stable-pod-stopped-on-the-decode-side-while-settling",
		policy: "bluegreen", op: "push", batchHold: false,
		shape: surgeTen(0, ""),
	},
	{
		name:   "sixteen-prefill-eight-decode-no-group-a-stable-pod-evicted-through-the-eviction-api-on-the-prefill-side-at-rest",
		policy: "none", op: "idle", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "sixteen-prefill-eight-decode-ratio-group-at-five-surge-ten-percent-slow-decode-the-manager-restarted-at-the-last-batch",
		policy: "ratio", op: "push", batchHold: true,
		shape: surgeTen(5, ""),
	},
	{
		name:   "sixteen-prefill-eight-decode-ratio-group-at-five-the-node-under-a-stable-pod-deleted-on-the-prefill-side-at-rest",
		policy: "ratio", op: "idle", batchHold: false,
		shape: recreateTen(5, ""),
	},
	{
		name:   "sixteen-prefill-eight-decode-ratio-group-at-ten-recreate-ten-percent-slow-decode-the-node-under-a-stable-pod-drained-on-the-prefill-side-at-the-first-new-pod",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(10, ""),
	},
	{
		name:   "sixteen-prefill-eight-decode-ratio-group-at-twenty-surge-ten-percent-slow-decode-a-stable-pod-preempted-on-the-decode-side-while-draining",
		policy: "ratio", op: "push", batchHold: true,
		shape: surgeTen(20, ""),
	},
	{
		name:   "sixteen-prefill-eight-decode-rolling-group-surge-ten-percent-a-stable-pod-crashing-on-the-decode-side-while-draining",
		policy: "rolling", op: "push", batchHold: true,
		shape: surgeTen(0, ""),
	},
	{
		name:   "sixteen-prefill-eight-decode-sequential-chain-recreate-ten-percent-slow-decode-a-stable-pod-refused-by-its-kubelet-on-the-prefill-side-on-the-held-roll",
		policy: "sequential", op: "held", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "thirty-prefill-ten-decode-blue-green-group-recreate-ten-percent-slow-decode-a-stable-pod-refused-by-its-kubelet-on-the-prefill-side-while-draining",
		policy: "bluegreen", op: "push", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "thirty-prefill-ten-decode-no-group-surge-ten-percent-the-kubelet-under-a-stable-pod-stopped-on-the-decode-side-at-the-first-new-pod",
		policy: "none", op: "push", batchHold: false,
		shape: surgeTen(0, ""),
	},
	{
		name:   "thirty-prefill-ten-decode-ratio-group-at-five-a-stable-pod-crashing-on-the-decode-side-at-rest",
		policy: "ratio", op: "idle", batchHold: false,
		shape: recreateTen(5, ""),
	},
	{
		name:   "thirty-prefill-ten-decode-ratio-group-at-ten-recreate-ten-percent-the-manager-restarted-while-settling",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(10, ""),
	},
	{
		name:   "thirty-prefill-ten-decode-ratio-group-at-twenty-surge-ten-percent-a-stable-pod-deleted-by-hand-on-the-decode-side-on-the-held-roll",
		policy: "ratio", op: "held", batchHold: true,
		shape: surgeTen(20, ""),
	},
	{
		name:   "thirty-prefill-ten-decode-rolling-group-surge-ten-percent-a-stable-pod-evicted-through-the-eviction-api-on-the-decode-side-while-draining",
		policy: "rolling", op: "push", batchHold: true,
		shape: surgeTen(0, ""),
	},
	{
		name:   "thirty-prefill-ten-decode-sequential-chain-recreate-ten-percent-slow-decode-the-node-under-a-stable-pod-drained-on-the-prefill-side-on-the-held-roll",
		policy: "sequential", op: "held", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "thirty-prefill-ten-decode-sequential-chain-surge-ten-percent-a-stable-pod-preempted-on-the-decode-side-while-draining",
		policy: "sequential", op: "push", batchHold: false,
		shape: surgeTen(0, ""),
	},
	{
		name:   "thirty-prefill-ten-decode-sequential-chain-surge-ten-percent-slow-decode-the-node-under-a-stable-pod-deleted-on-the-decode-side-at-the-last-batch",
		policy: "sequential", op: "push", batchHold: false,
		shape: surgeTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-behind-four-routers-blue-green-group-a-stable-pod-evicted-through-the-eviction-api-on-the-prefill-side-at-rest",
		policy: "bluegreen", op: "idle", batchHold: false,
		shape: withRouter(recreateTen(0, ""), intstr.FromString("10%")),
	},
	{
		name:   "twelve-prefill-eight-decode-behind-four-routers-ratio-group-at-five-surge-ten-percent-slow-decode-the-kubelet-under-a-stable-pod-stopped-on-the-prefill-side-while-draining",
		policy: "ratio", op: "push", batchHold: true,
		shape: withRouter(surgeTen(5, gpfDriftTwelveEight), intstr.FromString("10%")),
	},
	{
		name:   "twelve-prefill-eight-decode-behind-four-routers-ratio-group-at-ten-recreate-ten-percent-slow-decode-a-stable-pod-refused-by-its-kubelet-on-the-prefill-side-at-the-last-batch",
		policy: "ratio", op: "push", batchHold: true,
		shape: withRouter(recreateTen(10, gpfDriftTwelveEight), intstr.FromString("10%")),
	},
	{
		name:   "twelve-prefill-eight-decode-behind-four-routers-ratio-group-at-ten-surge-ten-percent-a-stable-pod-deleted-by-hand-on-the-decode-side-at-the-last-batch",
		policy: "ratio", op: "push", batchHold: true,
		shape: withRouter(surgeTen(10, gpfDriftTwelveEight), intstr.FromString("10%")),
	},
	{
		name:   "twelve-prefill-eight-decode-behind-four-routers-ratio-group-at-twenty-recreate-ten-percent-slow-decode-the-node-under-a-stable-pod-drained-on-the-prefill-side-while-settling",
		policy: "ratio", op: "push", batchHold: true,
		shape: withRouter(recreateTen(20, gpfDriftTwelveEight), intstr.FromString("10%")),
	},
	{
		name:   "twelve-prefill-eight-decode-behind-four-routers-ratio-group-at-twenty-surge-ten-percent-the-node-under-a-stable-pod-deleted-on-the-decode-side-on-the-held-roll",
		policy: "ratio", op: "held", batchHold: true,
		shape: withRouter(surgeTen(20, gpfDriftTwelveEight), intstr.FromString("10%")),
	},
	{
		name:   "twelve-prefill-eight-decode-behind-four-routers-rolling-group-recreate-ten-percent-slow-decode-the-manager-restarted-at-the-first-new-pod",
		policy: "rolling", op: "push", batchHold: true,
		shape: withRouter(recreateTen(0, ""), intstr.FromString("10%")),
	},
	{
		name:   "twelve-prefill-eight-decode-behind-four-routers-sequential-chain-recreate-ten-percent-slow-decode-a-stable-pod-preempted-on-the-prefill-side-at-the-first-new-pod",
		policy: "sequential", op: "push", batchHold: false,
		shape: withRouter(recreateTen(0, ""), intstr.FromString("10%")),
	},
	{
		name:   "twelve-prefill-eight-decode-behind-four-routers-sequential-chain-recreate-ten-percent-slow-decode-the-manager-restarted-on-the-held-roll",
		policy: "sequential", op: "held", batchHold: false,
		shape: withRouter(recreateTen(0, ""), intstr.FromString("10%")),
	},
	{
		name:   "twelve-prefill-eight-decode-blue-green-group-recreate-ten-percent-slow-decode-a-stable-pod-crashing-on-the-prefill-side-at-the-first-new-pod",
		policy: "bluegreen", op: "push", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-blue-green-group-recreate-ten-percent-slow-decode-a-stable-pod-deleted-by-hand-on-the-prefill-side-at-the-first-new-pod",
		policy: "bluegreen", op: "push", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-blue-green-group-recreate-ten-percent-slow-decode-a-stable-pod-evicted-through-the-eviction-api-on-the-prefill-side-at-the-first-new-pod",
		policy: "bluegreen", op: "push", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-blue-green-group-recreate-ten-percent-slow-decode-a-stable-pod-preempted-on-the-prefill-side-at-the-first-new-pod",
		policy: "bluegreen", op: "push", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-blue-green-group-recreate-ten-percent-slow-decode-a-stable-pod-refused-by-its-kubelet-on-the-prefill-side-at-the-first-new-pod",
		policy: "bluegreen", op: "push", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-blue-green-group-recreate-ten-percent-slow-decode-the-kubelet-under-a-stable-pod-stopped-on-the-prefill-side-at-the-first-new-pod",
		policy: "bluegreen", op: "push", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-blue-green-group-recreate-ten-percent-slow-decode-the-manager-restarted-at-the-first-new-pod",
		policy: "bluegreen", op: "push", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-blue-green-group-recreate-ten-percent-slow-decode-the-node-under-a-stable-pod-deleted-on-the-decode-side-on-the-held-roll",
		policy: "bluegreen", op: "held", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-blue-green-group-recreate-ten-percent-slow-decode-the-node-under-a-stable-pod-deleted-on-the-prefill-side-at-the-first-new-pod",
		policy: "bluegreen", op: "push", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-blue-green-group-recreate-ten-percent-slow-decode-the-node-under-a-stable-pod-drained-on-the-prefill-side-at-the-first-new-pod",
		policy: "bluegreen", op: "push", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-no-group-recreate-ten-percent-slow-decode-a-stable-pod-crashing-on-the-prefill-side-at-the-first-new-pod",
		policy: "none", op: "push", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-no-group-recreate-ten-percent-slow-decode-a-stable-pod-deleted-by-hand-on-the-prefill-side-at-the-first-new-pod",
		policy: "none", op: "push", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-no-group-recreate-ten-percent-slow-decode-a-stable-pod-deleted-by-hand-on-the-prefill-side-while-draining",
		policy: "none", op: "push", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-no-group-recreate-ten-percent-slow-decode-a-stable-pod-evicted-through-the-eviction-api-on-the-prefill-side-at-the-first-new-pod",
		policy: "none", op: "push", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-no-group-recreate-ten-percent-slow-decode-a-stable-pod-preempted-on-the-prefill-side-at-the-first-new-pod",
		policy: "none", op: "push", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-no-group-recreate-ten-percent-slow-decode-a-stable-pod-refused-by-its-kubelet-on-the-prefill-side-at-the-first-new-pod",
		policy: "none", op: "push", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-no-group-recreate-ten-percent-slow-decode-the-kubelet-under-a-stable-pod-stopped-on-the-prefill-side-at-the-first-new-pod",
		policy: "none", op: "push", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-no-group-recreate-ten-percent-slow-decode-the-manager-restarted-at-the-first-new-pod",
		policy: "none", op: "push", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-no-group-recreate-ten-percent-slow-decode-the-node-under-a-stable-pod-deleted-on-the-prefill-side-at-the-first-new-pod",
		policy: "none", op: "push", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-no-group-recreate-ten-percent-slow-decode-the-node-under-a-stable-pod-drained-on-the-prefill-side-at-the-first-new-pod",
		policy: "none", op: "push", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-no-group-surge-ten-percent-the-manager-restarted-on-the-held-roll",
		policy: "none", op: "held", batchHold: false,
		shape: surgeTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-five-recreate-ten-percent-slow-decode-a-stable-pod-crashing-on-the-prefill-side-at-the-first-new-pod",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(5, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-five-recreate-ten-percent-slow-decode-a-stable-pod-deleted-by-hand-on-the-prefill-side-at-the-first-new-pod",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(5, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-five-recreate-ten-percent-slow-decode-a-stable-pod-evicted-through-the-eviction-api-on-the-prefill-side-at-the-first-new-pod",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(5, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-five-recreate-ten-percent-slow-decode-a-stable-pod-preempted-on-the-prefill-side-at-the-first-new-pod",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(5, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-five-recreate-ten-percent-slow-decode-a-stable-pod-refused-by-its-kubelet-on-the-prefill-side-at-the-first-new-pod",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(5, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-five-recreate-ten-percent-slow-decode-the-kubelet-under-a-stable-pod-stopped-on-the-prefill-side-at-the-first-new-pod",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(5, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-five-recreate-ten-percent-slow-decode-the-manager-restarted-at-the-first-new-pod",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(5, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-five-recreate-ten-percent-slow-decode-the-node-under-a-stable-pod-deleted-on-the-prefill-side-at-the-first-new-pod",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(5, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-five-recreate-ten-percent-slow-decode-the-node-under-a-stable-pod-drained-on-the-prefill-side-at-the-first-new-pod",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(5, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-five-surge-ten-percent-a-stable-pod-crashing-on-the-decode-side-while-draining",
		policy: "ratio", op: "push", batchHold: true,
		shape: surgeTen(5, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-five-surge-ten-percent-a-stable-pod-preempted-on-the-decode-side-at-the-first-new-pod",
		policy: "ratio", op: "push", batchHold: true,
		shape: surgeTen(5, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-ten-recreate-ten-percent-slow-decode-a-stable-pod-crashing-on-the-prefill-side-at-the-first-new-pod",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(10, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-ten-recreate-ten-percent-slow-decode-a-stable-pod-deleted-by-hand-on-the-prefill-side-at-the-first-new-pod",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(10, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-ten-recreate-ten-percent-slow-decode-a-stable-pod-evicted-through-the-eviction-api-on-the-prefill-side-at-the-first-new-pod",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(10, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-ten-recreate-ten-percent-slow-decode-a-stable-pod-preempted-on-the-prefill-side-at-the-first-new-pod",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(10, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-ten-recreate-ten-percent-slow-decode-a-stable-pod-refused-by-its-kubelet-on-the-prefill-side-at-the-first-new-pod",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(10, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-ten-recreate-ten-percent-slow-decode-a-stable-pod-refused-by-its-kubelet-on-the-prefill-side-while-settling",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(10, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-ten-recreate-ten-percent-slow-decode-the-kubelet-under-a-stable-pod-stopped-on-the-decode-side-while-settling",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(10, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-ten-recreate-ten-percent-slow-decode-the-kubelet-under-a-stable-pod-stopped-on-the-prefill-side-at-the-first-new-pod",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(10, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-ten-recreate-ten-percent-slow-decode-the-manager-restarted-at-the-first-new-pod",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(10, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-ten-recreate-ten-percent-slow-decode-the-node-under-a-stable-pod-deleted-on-the-prefill-side-at-the-first-new-pod",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(10, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-ten-recreate-ten-percent-slow-decode-the-node-under-a-stable-pod-drained-on-the-prefill-side-at-the-first-new-pod",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(10, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-a-stable-pod-crashing-on-the-prefill-side-at-rest",
		policy: "ratio", op: "idle", batchHold: false,
		shape: recreateTen(20, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-a-stable-pod-deleted-by-hand-on-the-prefill-side-at-rest",
		policy: "ratio", op: "idle", batchHold: false,
		shape: recreateTen(20, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-a-stable-pod-evicted-through-the-eviction-api-on-the-prefill-side-at-rest",
		policy: "ratio", op: "idle", batchHold: false,
		shape: recreateTen(20, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-a-stable-pod-preempted-on-the-prefill-side-at-rest",
		policy: "ratio", op: "idle", batchHold: false,
		shape: recreateTen(20, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-a-stable-pod-refused-by-its-kubelet-on-the-prefill-side-at-rest",
		policy: "ratio", op: "idle", batchHold: false,
		shape: recreateTen(20, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-a-stable-pod-crashing-on-the-prefill-side-at-the-first-new-pod",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-a-stable-pod-crashing-on-the-prefill-side-while-draining",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-a-stable-pod-crashing-on-the-prefill-side-while-settling",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-a-stable-pod-deleted-by-hand-on-the-prefill-side-at-the-first-new-pod",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-a-stable-pod-deleted-by-hand-on-the-prefill-side-at-the-last-batch",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-a-stable-pod-deleted-by-hand-on-the-prefill-side-on-the-held-roll",
		policy: "ratio", op: "held", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-a-stable-pod-deleted-by-hand-on-the-prefill-side-while-draining",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-a-stable-pod-deleted-by-hand-on-the-prefill-side-while-settling",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-a-stable-pod-evicted-through-the-eviction-api-on-the-decode-side-at-the-last-batch",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-a-stable-pod-evicted-through-the-eviction-api-on-the-prefill-side-at-the-first-new-pod",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-a-stable-pod-evicted-through-the-eviction-api-on-the-prefill-side-at-the-last-batch",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-a-stable-pod-evicted-through-the-eviction-api-on-the-prefill-side-on-the-held-roll",
		policy: "ratio", op: "held", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-a-stable-pod-evicted-through-the-eviction-api-on-the-prefill-side-while-draining",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-a-stable-pod-evicted-through-the-eviction-api-on-the-prefill-side-while-settling",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-a-stable-pod-preempted-on-the-prefill-side-at-the-first-new-pod",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-a-stable-pod-preempted-on-the-prefill-side-at-the-last-batch",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-a-stable-pod-preempted-on-the-prefill-side-while-draining",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-a-stable-pod-preempted-on-the-prefill-side-while-settling",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-a-stable-pod-refused-by-its-kubelet-on-the-prefill-side-at-the-first-new-pod",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-a-stable-pod-refused-by-its-kubelet-on-the-prefill-side-at-the-last-batch",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-a-stable-pod-refused-by-its-kubelet-on-the-prefill-side-on-the-held-roll",
		policy: "ratio", op: "held", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-a-stable-pod-refused-by-its-kubelet-on-the-prefill-side-while-draining",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-a-stable-pod-refused-by-its-kubelet-on-the-prefill-side-while-settling",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-the-kubelet-under-a-stable-pod-stopped-on-the-prefill-side-at-the-first-new-pod",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-the-kubelet-under-a-stable-pod-stopped-on-the-prefill-side-while-draining",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-the-kubelet-under-a-stable-pod-stopped-on-the-prefill-side-while-settling",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-the-manager-restarted-at-the-first-new-pod",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-the-manager-restarted-at-the-last-batch",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-the-manager-restarted-on-the-held-roll",
		policy: "ratio", op: "held", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-the-manager-restarted-while-draining",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-the-manager-restarted-while-settling",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-the-node-under-a-stable-pod-deleted-on-the-prefill-side-at-the-first-new-pod",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-the-node-under-a-stable-pod-deleted-on-the-prefill-side-at-the-last-batch",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-the-node-under-a-stable-pod-deleted-on-the-prefill-side-on-the-held-roll",
		policy: "ratio", op: "held", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-the-node-under-a-stable-pod-deleted-on-the-prefill-side-while-draining",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-the-node-under-a-stable-pod-deleted-on-the-prefill-side-while-settling",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-the-node-under-a-stable-pod-drained-on-the-prefill-side-at-the-first-new-pod",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-the-node-under-a-stable-pod-drained-on-the-prefill-side-at-the-last-batch",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-the-node-under-a-stable-pod-drained-on-the-prefill-side-on-the-held-roll",
		policy: "ratio", op: "held", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-the-node-under-a-stable-pod-drained-on-the-prefill-side-while-draining",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-the-node-under-a-stable-pod-drained-on-the-prefill-side-while-settling",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(20, gpfDriftTwelveEight),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-the-kubelet-under-a-stable-pod-stopped-on-the-prefill-side-at-rest",
		policy: "ratio", op: "idle", batchHold: false,
		shape: recreateTen(20, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-the-manager-restarted-at-rest",
		policy: "ratio", op: "idle", batchHold: false,
		shape: recreateTen(20, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-the-node-under-a-stable-pod-deleted-on-the-prefill-side-at-rest",
		policy: "ratio", op: "idle", batchHold: false,
		shape: recreateTen(20, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-ratio-group-at-twenty-the-node-under-a-stable-pod-drained-on-the-prefill-side-at-rest",
		policy: "ratio", op: "idle", batchHold: false,
		shape: recreateTen(20, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-rolling-group-recreate-ten-percent-slow-decode-a-stable-pod-crashing-on-the-prefill-side-at-the-first-new-pod",
		policy: "rolling", op: "push", batchHold: true,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-rolling-group-recreate-ten-percent-slow-decode-a-stable-pod-deleted-by-hand-on-the-prefill-side-at-the-first-new-pod",
		policy: "rolling", op: "push", batchHold: true,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-rolling-group-recreate-ten-percent-slow-decode-a-stable-pod-evicted-through-the-eviction-api-on-the-prefill-side-at-the-first-new-pod",
		policy: "rolling", op: "push", batchHold: true,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-rolling-group-recreate-ten-percent-slow-decode-a-stable-pod-preempted-on-the-prefill-side-at-the-first-new-pod",
		policy: "rolling", op: "push", batchHold: true,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-rolling-group-recreate-ten-percent-slow-decode-a-stable-pod-refused-by-its-kubelet-on-the-prefill-side-at-the-first-new-pod",
		policy: "rolling", op: "push", batchHold: true,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-rolling-group-recreate-ten-percent-slow-decode-the-kubelet-under-a-stable-pod-stopped-on-the-prefill-side-at-the-first-new-pod",
		policy: "rolling", op: "push", batchHold: true,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-rolling-group-recreate-ten-percent-slow-decode-the-manager-restarted-at-the-first-new-pod",
		policy: "rolling", op: "push", batchHold: true,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-rolling-group-recreate-ten-percent-slow-decode-the-node-under-a-stable-pod-deleted-on-the-prefill-side-at-the-first-new-pod",
		policy: "rolling", op: "push", batchHold: true,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-rolling-group-recreate-ten-percent-slow-decode-the-node-under-a-stable-pod-drained-on-the-prefill-side-at-the-first-new-pod",
		policy: "rolling", op: "push", batchHold: true,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-rolling-group-the-node-under-a-stable-pod-drained-on-the-prefill-side-at-rest",
		policy: "rolling", op: "idle", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-sequential-chain-a-stable-pod-preempted-on-the-prefill-side-at-rest",
		policy: "sequential", op: "idle", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-sequential-chain-recreate-ten-percent-slow-decode-a-stable-pod-crashing-on-the-prefill-side-at-the-first-new-pod",
		policy: "sequential", op: "push", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-sequential-chain-recreate-ten-percent-slow-decode-a-stable-pod-deleted-by-hand-on-the-prefill-side-at-the-first-new-pod",
		policy: "sequential", op: "push", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-sequential-chain-recreate-ten-percent-slow-decode-a-stable-pod-evicted-through-the-eviction-api-on-the-prefill-side-at-the-first-new-pod",
		policy: "sequential", op: "push", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-sequential-chain-recreate-ten-percent-slow-decode-a-stable-pod-preempted-on-the-prefill-side-at-the-first-new-pod",
		policy: "sequential", op: "push", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-sequential-chain-recreate-ten-percent-slow-decode-a-stable-pod-refused-by-its-kubelet-on-the-prefill-side-at-the-first-new-pod",
		policy: "sequential", op: "push", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-sequential-chain-recreate-ten-percent-slow-decode-the-kubelet-under-a-stable-pod-stopped-on-the-prefill-side-at-the-first-new-pod",
		policy: "sequential", op: "push", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-sequential-chain-recreate-ten-percent-slow-decode-the-manager-restarted-at-the-first-new-pod",
		policy: "sequential", op: "push", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-sequential-chain-recreate-ten-percent-slow-decode-the-node-under-a-stable-pod-deleted-on-the-prefill-side-at-the-first-new-pod",
		policy: "sequential", op: "push", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-eight-decode-sequential-chain-recreate-ten-percent-slow-decode-the-node-under-a-stable-pod-drained-on-the-prefill-side-at-the-first-new-pod",
		policy: "sequential", op: "push", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-four-decode-blue-green-group-recreate-ten-percent-the-node-under-a-stable-pod-drained-on-the-prefill-side-at-the-last-batch",
		policy: "bluegreen", op: "push", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-four-decode-no-group-surge-ten-percent-slow-decode-a-stable-pod-refused-by-its-kubelet-on-the-decode-side-at-the-first-new-pod",
		policy: "none", op: "push", batchHold: false,
		shape: surgeTen(0, ""),
	},
	{
		name:   "twelve-prefill-four-decode-ratio-group-at-five-surge-ten-percent-a-stable-pod-evicted-through-the-eviction-api-on-the-decode-side-while-settling",
		policy: "ratio", op: "push", batchHold: true,
		shape: surgeTen(5, gpfDriftTwelveFour),
	},
	{
		name:   "twelve-prefill-four-decode-ratio-group-at-ten-a-stable-pod-preempted-on-the-prefill-side-at-rest",
		policy: "ratio", op: "idle", batchHold: false,
		shape: recreateTen(10, ""),
	},
	{
		name:   "twelve-prefill-four-decode-ratio-group-at-twenty-a-stable-pod-crashing-on-the-decode-side-at-rest",
		policy: "ratio", op: "idle", batchHold: false,
		shape: recreateTen(20, ""),
	},
	{
		name:   "twelve-prefill-four-decode-rolling-group-recreate-ten-percent-slow-decode-a-stable-pod-deleted-by-hand-on-the-prefill-side-on-the-held-roll",
		policy: "rolling", op: "held", batchHold: true,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-four-decode-rolling-group-recreate-ten-percent-slow-decode-the-manager-restarted-at-the-first-new-pod",
		policy: "rolling", op: "push", batchHold: true,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twelve-prefill-four-decode-rolling-group-surge-ten-percent-the-node-under-a-stable-pod-deleted-on-the-decode-side-at-the-last-batch",
		policy: "rolling", op: "push", batchHold: true,
		shape: surgeTen(0, ""),
	},
	{
		name:   "twelve-prefill-four-decode-sequential-chain-recreate-ten-percent-slow-decode-the-kubelet-under-a-stable-pod-stopped-on-the-prefill-side-while-draining",
		policy: "sequential", op: "push", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twenty-four-prefill-eight-decode-blue-green-group-a-stable-pod-deleted-by-hand-on-the-prefill-side-at-rest",
		policy: "bluegreen", op: "idle", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twenty-four-prefill-eight-decode-blue-green-group-surge-ten-percent-slow-decode-a-stable-pod-preempted-on-the-prefill-side-at-the-last-batch",
		policy: "bluegreen", op: "push", batchHold: false,
		shape: surgeTen(0, ""),
	},
	{
		name:   "twenty-four-prefill-eight-decode-no-group-surge-ten-percent-the-node-under-a-stable-pod-deleted-on-the-prefill-side-while-settling",
		policy: "none", op: "push", batchHold: false,
		shape: surgeTen(0, ""),
	},
	{
		name:   "twenty-four-prefill-eight-decode-ratio-group-at-five-recreate-ten-percent-a-stable-pod-refused-by-its-kubelet-on-the-decode-side-on-the-held-roll",
		policy: "ratio", op: "held", batchHold: true,
		shape: recreateTen(5, driftRebuiltOnTheTarget),
	},
	{
		name:   "twenty-four-prefill-eight-decode-ratio-group-at-ten-recreate-ten-percent-slow-decode-a-stable-pod-crashing-on-the-prefill-side-at-the-first-new-pod",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(10, ""),
	},
	{
		name:   "twenty-four-prefill-eight-decode-ratio-group-at-ten-surge-ten-percent-slow-decode-the-node-under-a-stable-pod-drained-on-the-decode-side-while-settling",
		policy: "ratio", op: "push", batchHold: true,
		shape: surgeTen(10, driftRebuiltOnTheTarget),
	},
	{
		name:   "twenty-four-prefill-eight-decode-ratio-group-at-twenty-recreate-ten-percent-slow-decode-the-kubelet-under-a-stable-pod-stopped-on-the-prefill-side-at-the-first-new-pod",
		policy: "ratio", op: "push", batchHold: true,
		shape: recreateTen(20, ""),
	},
	{
		name:   "twenty-four-prefill-eight-decode-ratio-group-at-twenty-surge-ten-percent-slow-decode-the-manager-restarted-while-draining",
		policy: "ratio", op: "push", batchHold: true,
		shape: surgeTen(20, ""),
	},
	{
		name:   "twenty-four-prefill-eight-decode-rolling-group-surge-ten-percent-a-stable-pod-refused-by-its-kubelet-on-the-decode-side-at-the-last-batch",
		policy: "rolling", op: "push", batchHold: true,
		shape: surgeTen(0, ""),
	},
	{
		name:   "twenty-four-prefill-eight-decode-sequential-chain-surge-ten-percent-a-stable-pod-evicted-through-the-eviction-api-on-the-decode-side-at-the-first-new-pod",
		policy: "sequential", op: "push", batchHold: false,
		shape: surgeTen(0, ""),
	},
	{
		name:   "twenty-prefill-ten-decode-blue-green-group-surge-ten-percent-slow-decode-a-stable-pod-crashing-on-the-decode-side-at-the-first-new-pod",
		policy: "bluegreen", op: "push", batchHold: false,
		shape: surgeTen(0, ""),
	},
	{
		name:   "twenty-prefill-ten-decode-no-group-recreate-ten-percent-slow-decode-the-manager-restarted-at-the-last-batch",
		policy: "none", op: "push", batchHold: false,
		shape: recreateTen(0, ""),
	},
	{
		name:   "twenty-prefill-ten-decode-no-group-surge-ten-percent-slow-decode-the-node-under-a-stable-pod-drained-on-the-decode-side-on-the-held-roll",
		policy: "none", op: "held", batchHold: false,
		shape: surgeTen(0, ""),
	},
	{
		name:   "twenty-prefill-ten-decode-ratio-group-at-five-a-stable-pod-refused-by-its-kubelet-on-the-prefill-side-at-rest",
		policy: "ratio", op: "idle", batchHold: false,
		shape: recreateTen(5, ""),
	},
	{
		name:   "twenty-prefill-ten-decode-ratio-group-at-five-surge-ten-percent-slow-decode-a-stable-pod-deleted-by-hand-on-the-decode-side-at-the-last-batch",
		policy: "ratio", op: "push", batchHold: true,
		shape: surgeTen(5, ""),
	},
	{
		name:   "twenty-prefill-ten-decode-ratio-group-at-ten-surge-ten-percent-the-node-under-a-stable-pod-deleted-on-the-decode-side-while-draining",
		policy: "ratio", op: "push", batchHold: true,
		shape: surgeTen(10, ""),
	},
	{
		name:   "twenty-prefill-ten-decode-ratio-group-at-twenty-the-kubelet-under-a-stable-pod-stopped-on-the-prefill-side-at-rest",
		policy: "ratio", op: "idle", batchHold: false,
		shape: recreateTen(20, ""),
	},
	{
		name:   "twenty-prefill-ten-decode-rolling-group-surge-ten-percent-a-stable-pod-evicted-through-the-eviction-api-on-the-decode-side-on-the-held-roll",
		policy: "rolling", op: "held", batchHold: true,
		shape: surgeTen(0, ""),
	},
	{
		name:   "twenty-prefill-ten-decode-rolling-group-surge-ten-percent-slow-decode-a-stable-pod-preempted-on-the-decode-side-while-settling",
		policy: "rolling", op: "push", batchHold: true,
		shape: surgeTen(0, ""),
	},
	{
		name:   "twenty-prefill-ten-decode-sequential-chain-surge-ten-percent-slow-decode-a-stable-pod-deleted-by-hand-on-the-decode-side-at-the-first-new-pod",
		policy: "sequential", op: "push", batchHold: false,
		shape: surgeTen(0, ""),
	},
}

func init() {
	groupPolicyFaultWalks = append(groupPolicyFaultWalks, groupPolicyFaultWalksGenGroupPolicyFaults...)
}
