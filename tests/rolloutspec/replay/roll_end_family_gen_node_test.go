package replay_test

// The gen-node family's rows of the roll-end table. A node stops under a
// Component at rest and takes every pod on it. Either the kubelet returns
// and the same pods serve again, or the force-delete policy frees the pod
// names and the engine rebuilds them on the other node. Every walk ends
// with every Instance Ready on one revision and nothing held.
var rollEndScenariosGenNode = []string{
	"node-notready-four-instances-one-lost-kubelet-back-rp-none-mig-auto",
	"node-notready-four-instances-one-lost-kubelet-back-rp-none-mig-never",
	"node-notready-four-instances-one-lost-kubelet-back-rp-recreate-mig-auto",
	"node-notready-four-instances-one-lost-kubelet-back-rp-recreate-mig-never",
	"node-notready-four-instances-one-lost-names-freed-rp-none-mig-auto",
	"node-notready-four-instances-one-lost-names-freed-rp-none-mig-never",
	"node-notready-four-instances-one-lost-names-freed-rp-recreate-mig-auto",
	"node-notready-four-instances-one-lost-names-freed-rp-recreate-mig-never",
	"node-notready-four-instances-two-lost-kubelet-back-rp-none-mig-auto",
	"node-notready-four-instances-two-lost-kubelet-back-rp-none-mig-never",
	"node-notready-four-instances-two-lost-kubelet-back-rp-recreate-mig-auto",
	"node-notready-four-instances-two-lost-kubelet-back-rp-recreate-mig-never",
	"node-notready-four-instances-two-lost-names-freed-rp-none-mig-auto",
	"node-notready-four-instances-two-lost-names-freed-rp-none-mig-never",
	"node-notready-four-instances-two-lost-names-freed-rp-recreate-mig-auto",
	"node-notready-four-instances-two-lost-names-freed-rp-recreate-mig-never",
	"node-notready-four-instances-three-lost-kubelet-back-rp-none-mig-auto",
	"node-notready-four-instances-three-lost-kubelet-back-rp-none-mig-never",
	"node-notready-four-instances-three-lost-kubelet-back-rp-recreate-mig-auto",
	"node-notready-four-instances-three-lost-kubelet-back-rp-recreate-mig-never",
	"node-notready-four-instances-three-lost-names-freed-rp-none-mig-auto",
	"node-notready-four-instances-three-lost-names-freed-rp-none-mig-never",
	"node-notready-four-instances-three-lost-names-freed-rp-recreate-mig-auto",
	"node-notready-four-instances-three-lost-names-freed-rp-recreate-mig-never",
	"node-notready-four-instances-four-lost-kubelet-back-rp-none-mig-auto",
	"node-notready-four-instances-four-lost-kubelet-back-rp-none-mig-never",
	"node-notready-four-instances-four-lost-kubelet-back-rp-recreate-mig-auto",
	"node-notready-four-instances-four-lost-kubelet-back-rp-recreate-mig-never",
	"node-notready-four-instances-four-lost-names-freed-rp-none-mig-auto",
	"node-notready-four-instances-four-lost-names-freed-rp-none-mig-never",
	"node-notready-four-instances-four-lost-names-freed-rp-recreate-mig-auto",
	"node-notready-four-instances-four-lost-names-freed-rp-recreate-mig-never",
	"node-notready-two-gangs-both-leaders-lost-kubelet-back-rp-none-mig-auto",
	"node-notready-two-gangs-both-leaders-lost-kubelet-back-rp-none-mig-never",
	"node-notready-two-gangs-both-leaders-lost-kubelet-back-rp-recreate-mig-auto",
	"node-notready-two-gangs-both-leaders-lost-kubelet-back-rp-recreate-mig-never",
	"node-notready-two-gangs-both-leaders-lost-names-freed-rp-none-mig-auto",
	"node-notready-two-gangs-both-leaders-lost-names-freed-rp-none-mig-never",
	"node-notready-two-gangs-both-leaders-lost-names-freed-rp-recreate-mig-auto",
	"node-notready-two-gangs-both-leaders-lost-names-freed-rp-recreate-mig-never",
	"node-notready-two-gangs-leader-worker-lost-kubelet-back-rp-none-mig-auto",
	"node-notready-two-gangs-leader-worker-lost-kubelet-back-rp-none-mig-never",
	"node-notready-two-gangs-leader-worker-lost-kubelet-back-rp-recreate-mig-auto",
	"node-notready-two-gangs-leader-worker-lost-kubelet-back-rp-recreate-mig-never",
	"node-notready-two-gangs-leader-worker-lost-names-freed-rp-none-mig-auto",
	"node-notready-two-gangs-leader-worker-lost-names-freed-rp-none-mig-never",
	"node-notready-two-gangs-leader-worker-lost-names-freed-rp-recreate-mig-auto",
	"node-notready-two-gangs-leader-worker-lost-names-freed-rp-recreate-mig-never",
	"node-notready-two-instances-one-lost-kubelet-back-default-policies",
	"node-notready-two-instances-one-lost-names-freed-default-policies",
	"node-notready-two-instances-two-lost-kubelet-back-default-policies",
	"node-notready-two-instances-two-lost-names-freed-default-policies",
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenNode...)
}
