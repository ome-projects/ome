//go:build kube137

package gangpack

import "k8s.io/client-go/tools/events"

const fleetAllocationGolden = "permit_fleet_allocations_kube137.json"

type testEventRecorder = events.EventRecorderLogger

func (w *fakeWaitingPod) Reject(string, string) bool {
	first := !w.rejected && !w.allowed
	w.rejected = true
	return first
}

func (w *fleetWaitingPod) Reject(string, string) bool {
	first := !w.rejected && !w.allowed
	w.rejected = true
	return first
}

func (w *signalledWaitingPod) Reject(plugin, msg string) bool {
	rejected := w.fakeWaitingPod.Reject(plugin, msg)
	w.once.Do(func() { close(w.rejection) })
	return rejected
}
