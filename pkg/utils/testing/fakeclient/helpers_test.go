package fakeclient

import (
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Tests can inspect private reads with a supplied object store.

// OwnClient gives tests access to the private reader with a stock tracker and read counters.
func (r *ReplayReads) OwnClient(store client.WithWatch) client.WithWatch {
	return r.privateClient(store)
}
