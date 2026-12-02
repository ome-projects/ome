package sliceprovision

import (
	"context"
	"errors"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/tpuslice"
)

// ErrInvalidDemand reports pods that select a provision-only pool but cannot
// fill a provisionable slice exactly. Retrying does not help until the pods
// or the configuration change.
var ErrInvalidDemand = errors.New("pods cannot be placed on a provisioned slice")

// Demand is the slice a slot's pods need.
type Demand struct {
	Shape     tpuslice.Shape
	SliceType string
}

// Resolve returns the slice one instance needs, given one spec per pod. It returns needed=false
// when provisioning is disabled, the pods select no topology, or the pool is static.
// Errors wrapping ErrInvalidDemand require a change to the pods or provisioning configuration.
func Resolve(ctx context.Context, nodes client.Reader, config *controllerconfig.TPUSliceProvisioningConfig, pods []*corev1.PodSpec) (d Demand, needed bool, err error) {
	if config == nil {
		return Demand{}, false, nil
	}
	shape, found, err := commonShape(config.ShapeKeys(), pods)
	if err != nil || !found {
		return Demand{}, false, err
	}
	hasNodes, err := hasProvisionOnlyNodes(ctx, nodes, config, shape.Accelerator)
	if err != nil || !hasNodes {
		return Demand{}, false, err
	}
	if err := requireNoSliceSelector(pods, config.NodeLabels.Slice); err != nil {
		return Demand{}, false, err
	}
	accelerator, err := requireConfiguredAccelerator(config, shape.Accelerator)
	if err != nil {
		return Demand{}, false, err
	}
	if err := requireProvisionableTopology(shape, accelerator); err != nil {
		return Demand{}, false, err
	}
	if err := requirePodsFillTopology(pods, config.ChipResource, shape.Topology, accelerator.ChipsPerHost); err != nil {
		return Demand{}, false, err
	}
	return Demand{Shape: shape, SliceType: accelerator.SliceType}, true, nil
}

// commonShape is the shape the pods select. The pods of one Instance share a
// slice, so all of them select the same shape or none does.
func commonShape(keys tpuslice.Keys, pods []*corev1.PodSpec) (tpuslice.Shape, bool, error) {
	var shape tpuslice.Shape
	selecting := 0
	for i, spec := range pods {
		if spec == nil {
			return tpuslice.Shape{}, false, fmt.Errorf("pod %d has no spec", i)
		}
		s, found, err := tpuslice.FromNodeSelector(spec.NodeSelector, keys)
		if err != nil {
			return tpuslice.Shape{}, false, fmt.Errorf("%w: pod %d: %w", ErrInvalidDemand, i, err)
		}
		if !found {
			continue
		}
		if selecting > 0 && s != shape {
			return tpuslice.Shape{}, false, fmt.Errorf("%w: pods select %s %s and %s %s; the pods of one instance share one slice",
				ErrInvalidDemand, shape.Accelerator, shape.Topology, s.Accelerator, s.Topology)
		}
		shape = s
		selecting++
	}
	if selecting == 0 {
		return tpuslice.Shape{}, false, nil
	}
	if selecting != len(pods) {
		return tpuslice.Shape{}, false, fmt.Errorf("%w: %d of %d pods select topology %s; the pods of one instance share one slice",
			ErrInvalidDemand, selecting, len(pods), shape.Topology)
	}
	return shape, true, nil
}

// hasProvisionOnlyNodes reports whether any node carries both the selected accelerator
// and the configured provision-only label.
func hasProvisionOnlyNodes(ctx context.Context, nodes client.Reader, config *controllerconfig.TPUSliceProvisioningConfig, accelerator string) (bool, error) {
	list := &corev1.NodeList{}
	if err := nodes.List(ctx, list, client.MatchingLabels{
		config.NodeLabels.Accelerator: accelerator,
		config.ProvisionOnly.Key:      config.ProvisionOnly.Value,
	}); err != nil {
		return false, fmt.Errorf("list provision-only nodes: %w", err)
	}
	return len(list.Items) > 0, nil
}

// requireNoSliceSelector rejects the first pod that selects a slice because
// the provisioner chooses one for the whole group.
func requireNoSliceSelector(pods []*corev1.PodSpec, sliceLabel string) error {
	for i, spec := range pods {
		if name, ok := spec.NodeSelector[sliceLabel]; ok {
			return fmt.Errorf("%w: pod %d selects slice %q; a provision-only pool's slice is provisioned for the pods",
				ErrInvalidDemand, i, name)
		}
	}
	return nil
}

func requireConfiguredAccelerator(config *controllerconfig.TPUSliceProvisioningConfig, name string) (controllerconfig.TPUSliceAccelerator, error) {
	accelerator, ok := config.Accelerators[name]
	if !ok {
		return controllerconfig.TPUSliceAccelerator{}, fmt.Errorf("%w: accelerator %q has provision-only nodes but no provisioning configuration",
			ErrInvalidDemand, name)
	}
	return accelerator, nil
}

func requireProvisionableTopology(shape tpuslice.Shape, accelerator controllerconfig.TPUSliceAccelerator) error {
	if accelerator.Allows(shape.Topology) {
		return nil
	}
	return fmt.Errorf("%w: topology %s is not provisionable for accelerator %q; provisionable: %s",
		ErrInvalidDemand, shape.Topology, shape.Accelerator, strings.Join(accelerator.Topologies, ", "))
}

// requirePodsFillTopology checks that the pods' chip requests fill each host and the whole slice exactly.
func requirePodsFillTopology(pods []*corev1.PodSpec, chipResource corev1.ResourceName, topology tpuslice.Topology, chipsPerHost int64) error {
	chips := make([]int64, len(pods))
	for i, spec := range pods {
		chips[i] = tpuslice.ContainerChips(spec.Containers, chipResource)
	}
	if err := tpuslice.Tile(topology, chipsPerHost, chips); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidDemand, err)
	}
	return nil
}
