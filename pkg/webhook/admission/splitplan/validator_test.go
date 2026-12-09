package splitplan

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

var splitMembers = []string{"member-a", "member-b", "member-c"}

// splitService is a Split service with 6 engines, the given decoder minimum
// and 3 routers, divided equally over member-a, member-b and member-c.
func splitService(decoders int) *v1beta1.InferenceService {
	var terms []v1beta1.ClusterAffinityTerm
	for _, name := range splitMembers {
		terms = append(terms, v1beta1.ClusterAffinityTerm{
			Weights: &v1beta1.ClusterAffinityWeights{
				Default: &v1beta1.ReplicaRatio{Min: ptr.To[int32](1), Max: ptr.To[int32](1)},
				Decoder: &v1beta1.ReplicaRatio{Min: ptr.To[int32](1), Max: ptr.To[int32](1)},
				Router:  &v1beta1.ReplicaRatio{Min: ptr.To[int32](1), Max: ptr.To[int32](1)},
			},
			MatchFields: []v1beta1.ClusterSelectorRequirement{{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{name}}},
		})
	}
	runner := func() *v1beta1.RunnerSpec {
		return &v1beta1.RunnerSpec{Container: corev1.Container{Name: "ome-container", Image: "img"}}
	}
	return &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "svc", Namespace: "default"},
		Spec: v1beta1.InferenceServiceSpec{
			Placement: &v1beta1.PlacementSpec{Policy: v1beta1.PlacementPolicyClusterAffinity, Mode: v1beta1.PlacementModeSplit, ClusterAffinity: terms},
			Engine:    &v1beta1.EngineSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(6)}, Runner: runner()},
			Decoder:   &v1beta1.DecoderSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(decoders)}, Runner: runner()},
			Router:    &v1beta1.RouterSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(3)}, Runner: runner()},
		},
	}
}

// splitPlanValidator reads the named WorkloadCluster registrations.
func splitPlanValidator(t *testing.T, members ...string) *Validator {
	t.Helper()
	var objects []client.Object
	for _, name := range members {
		objects = append(objects, &v1beta1.WorkloadCluster{ObjectMeta: metav1.ObjectMeta{Name: name}})
	}
	return &Validator{Reader: fakeclient.New(t, fakeclient.WithObjects(objects...))}
}

// Two decoders cannot give each of the three clusters holding engines one.
const heldPlan = "decoder minimum 2 cannot give each of the 3 "

func TestValidatorCreate(t *testing.T) {
	ctx := context.Background()
	v := splitPlanValidator(t, splitMembers...)

	_, err := v.ValidateCreate(ctx, splitService(5))
	require.NoError(t, err, "a plan every cluster can carry is admitted")

	_, err = v.ValidateCreate(ctx, splitService(2))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "the placement planner would hold this Split plan across the 3 registered WorkloadClusters")
	assert.Contains(t, err.Error(), heldPlan)
	assert.Equal(t, 1, strings.Count(err.Error(), heldPlan), "an error every cluster repeats is reported once")

	_, err = splitPlanValidator(t).ValidateCreate(ctx, splitService(2))
	require.NoError(t, err, "without registrations there is nothing to plan against")

	_, err = splitPlanValidator(t, "member-x").ValidateCreate(ctx, splitService(2))
	require.NoError(t, err, "replicas no registration matches stay unassigned until a matching cluster registers")

	_, err = (&Validator{}).ValidateCreate(ctx, splitService(2))
	require.NoError(t, err, "a validator without a Reader admits every service")

	notSplit := splitService(2)
	notSplit.Spec.Placement.Mode = v1beta1.PlacementModeAll
	_, err = v.ValidateCreate(ctx, notSplit)
	require.NoError(t, err, "only mode Split is planned")
}

func TestValidatorAdmitsWhenRegistrationsCannotBeRead(t *testing.T) {
	v := &Validator{Reader: fakeclient.New(t, fakeclient.WithInterceptors(interceptor.Funcs{
		List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
			return errors.New("connection refused")
		},
	}))}
	warnings, err := v.ValidateCreate(context.Background(), splitService(2))
	require.NoError(t, err)
	require.Len(t, warnings, 1)
	assert.Contains(t, warnings[0], "the Split plan was not checked")
}

func TestValidatorChecksStartingAllocation(t *testing.T) {
	ctx := context.Background()
	v := splitPlanValidator(t, splitMembers...)
	old := splitService(5)
	old.Spec.Decoder = nil
	old.UID = "source"
	terms := old.Spec.Placement.ClusterAffinity
	for i := range terms {
		terms[i].Weights.Decoder = nil
	}
	old.Spec.Placement.ClusterAffinity = terms[:2]
	_, err := v.ValidateCreate(ctx, old)
	require.NoError(t, err, "the starting layout is valid")
	old.Status.Placement = &v1beta1.PlacementStatus{Plan: &v1beta1.PlacementPlanStatus{SourceUID: old.UID}}
	for _, name := range splitMembers[:2] {
		old.Status.Placement.Candidates = append(old.Status.Placement.Candidates, v1beta1.CandidatePlacement{
			Cluster: name, Allocation: &v1beta1.CandidateAllocationStatus{OriginalReplicas: 3, CurrentReplicas: 3, DesiredReplicas: 3},
		})
	}
	grow := old.DeepCopy()
	grow.Spec.Engine.MinReplicas = ptr.To(60)
	grow.Status = v1beta1.InferenceServiceStatus{}
	_, err = v.ValidateUpdate(ctx, old, grow)
	require.NoError(t, err, "the same members keep their routers while their engines grow")

	addMember := grow.DeepCopy()
	addMember.Spec.Placement.ClusterAffinity = terms
	_, err = v.ValidateCreate(ctx, addMember)
	require.NoError(t, err, "the final plan can give all three members a router")
	_, err = v.ValidateUpdate(ctx, old, addMember)
	require.ErrorContains(t, err, "cannot start this Split update from the current allocation")
	require.ErrorContains(t, err, "router minimum 1 cannot give each of the 2")

	for i := range addMember.Spec.Placement.ClusterAffinity {
		weights := addMember.Spec.Placement.ClusterAffinity[i].Weights
		weights.Engine = weights.Default
		weights.Default, weights.Router = nil, nil
	}
	addMember.Spec.Router.MinReplicas = ptr.To(2)
	_, err = v.ValidateUpdate(ctx, old, addMember)
	require.NoError(t, err, "fixed routers on every member do not divide by engine count")
}

func TestValidatorUpdate(t *testing.T) {
	ctx := context.Background()
	v := splitPlanValidator(t, splitMembers...)

	_, err := v.ValidateUpdate(ctx, splitService(5), splitService(2))
	require.Error(t, err, "an update that breaks a plan the planner could carry is refused")
	assert.Contains(t, err.Error(), heldPlan)

	held := splitService(2)
	edited := splitService(2)
	edited.Spec.Engine.MaxReplicas = 12
	_, err = v.ValidateUpdate(ctx, held, edited)
	require.NoError(t, err, "a service the planner already holds keeps accepting edits")

	relabeled := splitService(2)
	relabeled.Labels = map[string]string{"team": "a"}
	_, err = splitPlanValidator(t, splitMembers...).ValidateUpdate(ctx, splitService(2), relabeled)
	require.NoError(t, err, "an update that leaves the spec alone is admitted")

	deleting := splitService(5)
	deleting.DeletionTimestamp = ptr.To(metav1.Now())
	_, err = v.ValidateUpdate(ctx, deleting, splitService(2))
	require.NoError(t, err, "a service under deletion is admitted")
}

func TestStrictValidator(t *testing.T) {
	ctx := context.Background()
	strict := func(members ...string) *Validator {
		v := splitPlanValidator(t, members...)
		v.Strict = true
		return v
	}

	_, err := strict(splitMembers...).ValidateCreate(ctx, splitService(5))
	require.NoError(t, err, "a plan every cluster can carry is admitted")

	_, err = strict().ValidateCreate(ctx, splitService(5))
	require.ErrorContains(t, err, "no WorkloadCluster is registered", "a Split service needs registrations to plan against")

	_, err = strict("member-x").ValidateCreate(ctx, splitService(5))
	require.ErrorContains(t, err, "replicas are unassigned", "replicas no registration matches are refused")

	_, err = strict(splitMembers...).ValidateUpdate(ctx, splitService(2), splitService(2))
	require.ErrorContains(t, err, heldPlan, "an unchanged spec is planned again")

	edited := splitService(2)
	edited.Spec.Engine.MaxReplicas = 12
	_, err = strict(splitMembers...).ValidateUpdate(ctx, splitService(2), edited)
	require.ErrorContains(t, err, heldPlan, "an edit to a held service is refused while it still cannot plan")

	deleting := splitService(5)
	deleting.DeletionTimestamp = ptr.To(metav1.Now())
	_, err = strict(splitMembers...).ValidateUpdate(ctx, deleting, splitService(2))
	require.NoError(t, err, "a service under deletion is admitted")

	failing := &Validator{Strict: true, Reader: fakeclient.New(t, fakeclient.WithInterceptors(interceptor.Funcs{
		List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
			return errors.New("connection refused")
		},
	}))}
	warnings, err := failing.ValidateCreate(ctx, splitService(2))
	require.NoError(t, err, "a failed read still admits")
	require.Len(t, warnings, 1)
}

// sourceRules refuses a service with no engine and warns about every other
// one, standing in for the InferenceService validator's own rules.
type sourceRules struct{}

func (sourceRules) ValidateCreate(_ context.Context, isvc *v1beta1.InferenceService) (admission.Warnings, error) {
	return sourceRules{}.check(isvc)
}

func (sourceRules) ValidateUpdate(_ context.Context, _, isvc *v1beta1.InferenceService) (admission.Warnings, error) {
	return sourceRules{}.check(isvc)
}

func (sourceRules) ValidateDelete(context.Context, *v1beta1.InferenceService) (admission.Warnings, error) {
	return nil, nil
}

func (sourceRules) check(isvc *v1beta1.InferenceService) (admission.Warnings, error) {
	if isvc.Spec.Engine == nil {
		return nil, errors.New("spec.engine is required")
	}
	return admission.Warnings{"source checked"}, nil
}

// The source rules run before the plan, on every placement mode, and their
// refusal stands without a plan; their warnings join the plan's outcome.
func TestValidatorChecksTheSourceFirst(t *testing.T) {
	ctx := context.Background()
	v := splitPlanValidator(t, splitMembers...)
	v.Strict, v.Source = true, sourceRules{}

	noEngine := splitService(5)
	noEngine.Spec.Engine = nil
	_, err := v.ValidateCreate(ctx, noEngine)
	require.EqualError(t, err, "spec.engine is required")
	_, err = v.ValidateUpdate(ctx, splitService(5), noEngine)
	require.EqualError(t, err, "spec.engine is required")

	copies := splitService(5)
	copies.Spec.Placement.Mode = v1beta1.PlacementModeAll
	copies.Spec.Engine = nil
	_, err = v.ValidateCreate(ctx, copies)
	require.EqualError(t, err, "spec.engine is required", "a service the planner does not divide is still checked")

	warnings, err := v.ValidateCreate(ctx, splitService(2))
	assert.Equal(t, admission.Warnings{"source checked"}, warnings)
	require.ErrorContains(t, err, heldPlan, "a source that passes is still planned")

	warnings, err = v.ValidateUpdate(ctx, splitService(5), splitService(5))
	require.NoError(t, err)
	assert.Equal(t, admission.Warnings{"source checked"}, warnings)

	deleting := splitService(5)
	deleting.DeletionTimestamp = ptr.To(metav1.Now())
	_, err = v.ValidateUpdate(ctx, deleting, noEngine)
	require.NoError(t, err, "a service under deletion is admitted")

	v.Strict = false
	_, err = v.ValidateUpdate(ctx, noEngine, noEngine)
	require.EqualError(t, err, "spec.engine is required", "source rules still run on an unchanged spec when not strict")
	warnings, err = v.ValidateUpdate(ctx, splitService(2), splitService(2))
	require.NoError(t, err, "an unchanged spec skips only the Split plan check when not strict")
	assert.Equal(t, admission.Warnings{"source checked"}, warnings)
}
