package sliceadmission

import (
	"context"
	"testing"

	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing/v1beta2"
)

func kueueScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := kueue.AddToScheme(scheme); err != nil {
		t.Fatalf("add kueue to scheme: %v", err)
	}
	return scheme
}

func TestGovernsFollowsLocalQueueToClusterQueue(t *testing.T) {
	objs := []client.Object{
		admissionCheck("slice-check", ourController),
		admissionCheck("other-check", "example.com/other"),
		utiltesting.MakeClusterQueue("cq-ours").AdmissionChecks("other-check", "slice-check").Obj(),
		utiltesting.MakeClusterQueue("cq-theirs").AdmissionChecks("other-check").Obj(),
		utiltesting.MakeClusterQueue("cq-none").Obj(),
		utiltesting.MakeLocalQueue("lq-ours", "team-a").ClusterQueue("cq-ours").Obj(),
		utiltesting.MakeLocalQueue("lq-theirs", "team-a").ClusterQueue("cq-theirs").Obj(),
		utiltesting.MakeLocalQueue("lq-none", "team-a").ClusterQueue("cq-none").Obj(),
		utiltesting.MakeLocalQueue("lq-no-cq", "team-a").ClusterQueue("cq-missing").Obj(),
	}
	checks := Checks{
		ControllerName: ourController,
		Reader:         fake.NewClientBuilder().WithScheme(kueueScheme(t)).WithObjects(objs...).Build(),
	}

	names, err := checks.Names(context.Background())
	if err != nil {
		t.Fatalf("Names: %v", err)
	}
	if names.Len() != 1 || !names.Has("slice-check") {
		t.Fatalf("Names = %v, want only slice-check", names.UnsortedList())
	}

	for _, tc := range []struct {
		localQueue string
		want       bool
	}{
		{localQueue: "lq-ours", want: true},
		{localQueue: "lq-theirs", want: false},
		{localQueue: "lq-none", want: false},
		{localQueue: "lq-no-cq", want: false},
		{localQueue: "lq-missing", want: false},
		{localQueue: "", want: false},
	} {
		got, err := checks.Governs(context.Background(), "team-a", tc.localQueue)
		if err != nil {
			t.Fatalf("Governs(%q): %v", tc.localQueue, err)
		}
		if got != tc.want {
			t.Errorf("Governs(%q) = %v, want %v", tc.localQueue, got, tc.want)
		}
	}
}
