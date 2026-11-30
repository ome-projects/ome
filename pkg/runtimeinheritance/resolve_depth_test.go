package runtimeinheritance

import (
	"context"
	"errors"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

func TestResolveDepthBoundComesFromConfig(t *testing.T) {
	runtimes := map[string]*RuntimeRef{}
	for i := 0; i < 8; i++ {
		name := string(rune('a' + i))
		ref := &RuntimeRef{Name: name, Spec: &v1beta1.ServingRuntimeSpec{}}
		if i < 7 {
			ref.ParentName = string(rune('a' + i + 1))
		}
		runtimes[name] = ref
	}
	fetch := func(_ context.Context, name string) (*RuntimeRef, error) {
		if ref, ok := runtimes[name]; ok {
			return ref, nil
		}
		return nil, ErrParentNotFound
	}

	if _, chain, err := Resolve(context.Background(), runtimes["a"], fetch, 0); err != nil || len(chain) != 8 {
		t.Fatalf("no bound: want the whole chain, got %v, %v", chain, err)
	}
	if _, chain, err := Resolve(context.Background(), runtimes["a"], fetch, 8); err != nil || len(chain) != 8 {
		t.Fatalf("eight runtimes fit a limit of eight: got %v, %v", chain, err)
	}
	var tooDeep *MaxDepthExceededError
	if _, _, err := Resolve(context.Background(), runtimes["a"], fetch, 5); !errors.As(err, &tooDeep) {
		t.Fatalf("bound 5: want the depth error, got %v", err)
	}
	runtimes["h"].ParentName = "a"
	var cycle *CycleError
	if _, _, err := Resolve(context.Background(), runtimes["a"], fetch, 0); !errors.As(err, &cycle) {
		t.Fatalf("no bound: a cycle must still be refused, got %v", err)
	}
}
