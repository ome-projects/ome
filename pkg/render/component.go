package render

import (
	"context"
	"fmt"
	"math"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

// Rendered is one component's render output: the templates and the fields the
// projector copies onto the replica beside the runners.
type Rendered struct {
	Templates
	ComponentExt *v1beta1.ComponentExtensionSpec
}

// Runners is the runner list an InferenceReplica stores for the component. It
// is derived from the templates at call time, so a caller that edits a template
// after rendering (the router component stamps its service account onto
// Primary) calls it afterwards so the edit reaches the runners.
func (r Rendered) Runners() []v1beta1.Runner {
	return Runners(r.Templates, r.ComponentExt)
}

// Specs are the merged role specs a service declares; a nil entry means the
// service has no such role.
type Specs = v1beta1.RoleSpecs

// A MultiNode group can contain just its leader. An OMENative worker runner
// must contain at least one pod. Both counts must leave room for the leader.
func validateWorkerCount(mode constants.DeploymentModeType, role v1beta1.ComponentType, leader *v1beta1.LeaderSpec, worker *v1beta1.WorkerSpec) error {
	if leader == nil || worker == nil || (mode != constants.OMENative && mode != constants.MultiNode) {
		return nil
	}
	minimum, requirement := 1, "positive"
	if mode == constants.MultiNode {
		minimum, requirement = 0, "nonnegative"
	}
	if worker.Size == nil || *worker.Size < minimum {
		return fmt.Errorf("%s needs a %s resolved worker count. Set worker.size on the service or runtime, or set deploy.replicas.defaultWorkerSize", role, requirement)
	}
	if *worker.Size >= math.MaxInt32 {
		return fmt.Errorf("%s worker.size %d plus its leader exceeds the largest 32-bit pod count", role, *worker.Size)
	}
	return nil
}

// ComponentName is the object name of a component: the service name and the
// role, joined by a dash. Pods, Services and projected replicas derive from it.
func ComponentName(service *v1beta1.InferenceService, c v1beta1.ComponentType) string {
	return service.Name + "-" + string(c)
}

// RuntimeDeclaresPiece reports whether a runtime declares the role spec for
// component c, its piece (engineConfig for the engine, and so on). It is
// false when the runtime declares no such role, or c is not a role, and a
// replica of that component cannot render from the runtime. Admission and
// the replica controller share this check so both mean the same thing by
// "has the piece".
func RuntimeDeclaresPiece(rt *v1beta1.ServingRuntimeSpec, c v1beta1.ComponentType) bool {
	return v1beta1.PieceOf(rt, c) != nil
}

// RenderComponent renders the role c of service from its merged spec.
func RenderComponent(ctx context.Context, p *Piece, service *v1beta1.InferenceService, specs Specs, c v1beta1.ComponentType) (Rendered, error) {
	switch c {
	case v1beta1.EngineComponent:
		return RenderEngine(ctx, p, service, specs.Engine)
	case v1beta1.DecoderComponent:
		return RenderDecoder(ctx, p, service, specs.Decoder)
	case v1beta1.EncoderComponent:
		return RenderEncoder(ctx, p, service, specs.Encoder)
	case v1beta1.RouterComponent:
		return RenderRouter(ctx, p, service, specs.Router)
	}
	return Rendered{}, fmt.Errorf("component %q cannot be rendered", c)
}
