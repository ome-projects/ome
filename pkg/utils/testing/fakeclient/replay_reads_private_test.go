package fakeclient

import "sigs.k8s.io/controller-runtime/pkg/client"

// OwnClient gives tests access to the private reader with a stock tracker and read counters.
func (r *ReplayReads) OwnClient(store client.WithWatch) client.WithWatch {
	return r.privateClient(store)
}
