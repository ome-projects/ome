package fakeclient

import (
	"reflect"
	"testing"

	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type replayComparison struct {
	t           testing.TB
	gets, lists int
	hits        int
}

type replayListComparison struct {
	want client.ObjectList
	err  error
}

// Save the result of a direct list before the reader returns it. Calling the
// store twice could run a selector or a field index twice for the same item.
func (list *replayListComparison) fromStore(result client.ObjectList, err error) error {
	if list != nil && list.want == nil {
		list.want = result.DeepCopyObject().(client.ObjectList)
		list.err = err
	}
	return err
}

func (check *replayComparison) compareList(got client.ObjectList, list *replayListComparison, err *error) {
	check.t.Helper()
	if list.want == nil {
		check.t.Fatalf("List of %T returned without a store answer to compare", got)
	}
	check.compare(got, list.want, err, list.err)
}

// CompareWithStore checks each Get and List against the store before the caller can change the answer.
func (r *ReplayReads) CompareWithStore(t testing.TB) {
	check := &replayComparison{t: t}
	r.check = check
	t.Cleanup(func() {
		r.check = nil
		t.Logf("compared %d Gets and %d Lists with the store, including %d reused answers", check.gets, check.lists, check.hits)
		if check.gets == 0 || check.lists == 0 || check.hits == 0 {
			t.Error("the comparison needs Gets, Lists and a reused answer")
		}
	})
}

func (check *replayComparison) reusedAnswer() {
	if check != nil {
		check.hits++
	}
}

func (check *replayComparison) compare(got, want runtime.Object, gotErr *error, wantErr error) {
	check.t.Helper()
	if !reflect.DeepEqual(wantErr, *gotErr) {
		check.t.Fatalf("read %d of %T returned error %v, store returned %v", check.gets+check.lists, got, *gotErr, wantErr)
	}
	if !reflect.DeepEqual(want, got) {
		check.t.Fatalf("read %d of %T returned a different object from the store", check.gets+check.lists, got)
	}
}
