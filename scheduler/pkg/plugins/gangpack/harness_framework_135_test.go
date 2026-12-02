//go:build !kube137

package gangpack

import "k8s.io/client-go/tools/events"

const fleetAllocationGolden = "permit_fleet_allocations.json"

type testEventRecorder = events.EventRecorder

func (w *fakeWaitingPod) Reject(string, string) { w.rejected = true }

func (w *fleetWaitingPod) Reject(string, string) { w.rejected = true }

func (w *signalledWaitingPod) Reject(plugin, msg string) {
	w.fakeWaitingPod.Reject(plugin, msg)
	w.once.Do(func() { close(w.rejection) })
}
