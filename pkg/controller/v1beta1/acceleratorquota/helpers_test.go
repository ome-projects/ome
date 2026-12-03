package acceleratorquota

import (
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// Quota reconciliation handles failed reads and writes.

// quotaGR is the group-resource the apiserver would name in a conflict or
// not-found for these objects.
var quotaGR = schema.GroupResource{Group: "ome.io", Resource: "acceleratorquotas"}
