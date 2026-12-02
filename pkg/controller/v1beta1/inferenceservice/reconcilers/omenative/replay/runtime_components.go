package replay

import (
	"fmt"
	"maps"
	"slices"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

func (s *RuntimeState) pieces() []v1beta1.ComponentType {
	if s.Components == nil {
		return v1beta1.RoleTypes()
	}
	return s.Components
}

func (s *RuntimeState) validate(service map[string]ComponentState) error {
	if s.Image == "" {
		return fmt.Errorf("the runtime declares no image")
	}
	if s.Components == nil {
		return nil
	}
	if err := checkRuntimeComponents(s.Components, v1beta1.RoleTypes()); err != nil {
		return err
	}
	for name, component := range service {
		if component.Image == "" && !slices.Contains(s.Components, v1beta1.ComponentType(name)) {
			return fmt.Errorf("component %q needs an image because the runtime has no %s runner", name, name)
		}
	}
	return nil
}

// A runtime can supply a runner even when this service has no pods for it.
// Check every requested component before changing the first runner.
func (r *runtimeFixture) runtimePieces(ev TimelineEvent) ([]v1beta1.ComponentType, error) {
	available := slices.Sorted(maps.Keys(r.live))
	pieces := ev.Args.Components
	if ev.Args.Component != "" {
		if pieces != nil {
			return nil, fmt.Errorf("replay: %s: choose either component or components for one runtime edit", ev.Key())
		}
		pieces = []v1beta1.ComponentType{v1beta1.ComponentType(ev.Args.Component)}
	}
	if pieces == nil {
		return available, nil
	}
	if err := checkRuntimeComponents(pieces, available); err != nil {
		return nil, fmt.Errorf("replay: %s: %w", ev.Key(), err)
	}
	return pieces, nil
}

func checkRuntimeComponents(pieces, available []v1beta1.ComponentType) error {
	if len(pieces) == 0 {
		return fmt.Errorf("name at least one runtime component")
	}
	for i, c := range pieces {
		if !slices.Contains(available, c) {
			return fmt.Errorf("the runtime has no component %q", c)
		}
		if slices.Contains(pieces[:i], c) {
			return fmt.Errorf("the runtime component list names %q twice", c)
		}
	}
	return nil
}
