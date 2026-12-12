package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

// The gen-node family's rows of the stopped-node table: per walk, the
// Instances of each member with a pod on the stopped node. Where the
// scheduler puts the pods decides that split, so the walks stage many
// splits. Of four engine Instances the node takes one, two, three or all
// four. Of four prefill, four decode and two routers it takes one to four
// of the first, none to four of the second and none to two of the third,
// as each row says. Of two gangs it takes both, since it holds one member
// of each, and one router where the service has routers.
var stoppedNodeServiceWalksGenNode = []stoppedNodeServiceWalk{
	{"node-notready-four-engines-two-lost-rolling-serve-again", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2}},
	{"node-notready-four-engines-two-lost-rolling-rebuilt", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2}},
	{"node-notready-four-engines-two-lost-no-group-serve-again", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2}},
	{"node-notready-four-engines-two-lost-no-group-rebuilt", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2}},
	{"node-notready-four-engines-three-lost-rolling-serve-again", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 3}},
	{"node-notready-four-engines-three-lost-rolling-rebuilt", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 3}},
	{"node-notready-four-engines-three-lost-no-group-serve-again", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 3}},
	{"node-notready-four-engines-three-lost-no-group-rebuilt", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 3}},
	{"node-notready-four-engines-one-lost-rolling-serve-again", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 1}},
	{"node-notready-four-engines-one-lost-no-group-serve-again", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 1}},
	{"node-notready-four-engines-four-lost-rolling-serve-again", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 4}},
	{"node-notready-four-engines-four-lost-rolling-rebuilt", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 4}},
	{"node-notready-pd-four-four-two-two-one-lost-rolling-serve-again", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 2, v1beta1.RouterComponent: 1}},
	{"node-notready-pd-four-four-two-two-one-lost-rolling-rebuilt", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 2, v1beta1.RouterComponent: 1}},
	{"node-notready-pd-four-four-two-two-one-lost-no-group-serve-again", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 2, v1beta1.RouterComponent: 1}},
	{"node-notready-pd-four-four-two-two-one-lost-no-group-rebuilt", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 2, v1beta1.RouterComponent: 1}},
	{"node-notready-pd-four-four-three-three-one-lost-rolling-serve-again", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 3, v1beta1.DecoderComponent: 3, v1beta1.RouterComponent: 1}},
	{"node-notready-pd-four-four-three-three-one-lost-rolling-rebuilt", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 3, v1beta1.DecoderComponent: 3, v1beta1.RouterComponent: 1}},
	{"node-notready-pd-four-four-three-three-one-lost-no-group-serve-again", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 3, v1beta1.DecoderComponent: 3, v1beta1.RouterComponent: 1}},
	{"node-notready-pd-four-four-three-three-one-lost-no-group-rebuilt", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 3, v1beta1.DecoderComponent: 3, v1beta1.RouterComponent: 1}},
	{"node-notready-pd-four-four-one-none-one-lost-rolling-serve-again", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 1, v1beta1.RouterComponent: 1}},
	{"node-notready-pd-four-four-one-one-one-lost-no-group-serve-again", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 1, v1beta1.DecoderComponent: 1, v1beta1.RouterComponent: 1}},
	{"node-notready-pd-four-four-one-three-none-lost-rolling-serve-again", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 1, v1beta1.DecoderComponent: 3}},
	{"node-notready-pd-four-four-two-none-none-lost-no-group-serve-again", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2}},
	{"node-notready-pd-four-four-two-one-two-lost-rolling-serve-again", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1, v1beta1.RouterComponent: 2}},
	{"node-notready-pd-four-four-two-one-two-lost-no-group-serve-again", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 1, v1beta1.RouterComponent: 2}},
	{"node-notready-pd-four-four-two-three-one-lost-no-group-serve-again", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 3, v1beta1.RouterComponent: 1}},
	{"node-notready-pd-four-four-three-one-none-lost-no-group-rebuilt", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 3, v1beta1.DecoderComponent: 1}},
	{"node-notready-pd-four-four-three-one-two-lost-rolling-rebuilt", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 3, v1beta1.DecoderComponent: 1, v1beta1.RouterComponent: 2}},
	{"node-notready-pd-four-four-three-two-none-lost-rolling-serve-again", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 3, v1beta1.DecoderComponent: 2}},
	{"node-notready-pd-four-four-three-two-one-lost-rolling-serve-again", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 3, v1beta1.DecoderComponent: 2, v1beta1.RouterComponent: 1}},
	{"node-notready-pd-four-four-three-three-two-lost-rolling-rebuilt", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 3, v1beta1.DecoderComponent: 3, v1beta1.RouterComponent: 2}},
	{"node-notready-pd-four-four-three-four-none-lost-rolling-serve-again", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 3, v1beta1.DecoderComponent: 4}},
	{"node-notready-pd-four-four-three-four-two-lost-rolling-rebuilt", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 3, v1beta1.DecoderComponent: 4, v1beta1.RouterComponent: 2}},
	{"node-notready-pd-four-four-four-two-none-lost-rolling-serve-again", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 4, v1beta1.DecoderComponent: 2}},
	{"node-notready-pd-four-four-four-two-one-lost-no-group-serve-again", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 4, v1beta1.DecoderComponent: 2, v1beta1.RouterComponent: 1}},
	{"node-notready-pd-four-four-four-three-one-lost-no-group-serve-again", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 4, v1beta1.DecoderComponent: 3, v1beta1.RouterComponent: 1}},
	{"node-notready-pd-four-four-four-three-one-lost-no-group-rebuilt", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 4, v1beta1.DecoderComponent: 3, v1beta1.RouterComponent: 1}},
	{"node-notready-pd-four-four-four-four-one-lost-no-group-rebuilt", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 4, v1beta1.DecoderComponent: 4, v1beta1.RouterComponent: 1}},
	{"node-notready-two-engine-gangs-both-lost-rolling-serve-again", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2}},
	{"node-notready-two-engine-gangs-both-lost-rolling-rebuilt", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2}},
	{"node-notready-two-engine-gangs-both-lost-no-group-serve-again", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2}},
	{"node-notready-two-engine-gangs-both-lost-no-group-rebuilt", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2}},
	{"node-notready-two-engine-gangs-two-routers-both-one-lost-no-group-serve-again", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.RouterComponent: 1}},
	{"node-notready-two-engine-gangs-two-routers-both-one-lost-no-group-rebuilt", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.RouterComponent: 1}},
	{"node-notready-pd-two-two-gangs-both-both-one-lost-rolling-serve-again", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 2, v1beta1.RouterComponent: 1}},
	{"node-notready-pd-two-two-gangs-both-both-one-lost-rolling-rebuilt", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 2, v1beta1.RouterComponent: 1}},
	{"node-notready-pd-two-two-gangs-both-both-one-lost-no-group-serve-again", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 2, v1beta1.RouterComponent: 1}},
	{"node-notready-pd-two-two-gangs-both-both-one-lost-no-group-rebuilt", map[v1beta1.ComponentType]int32{v1beta1.EngineComponent: 2, v1beta1.DecoderComponent: 2, v1beta1.RouterComponent: 1}},
}

func init() {
	stoppedNodeServiceWalks = append(stoppedNodeServiceWalks, stoppedNodeServiceWalksGenNode...)
}
