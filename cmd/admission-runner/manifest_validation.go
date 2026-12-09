package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type clusterPlan struct {
	OMERevision      string                  `json:"omeRevision"`
	ManagerNamespace string                  `json:"managerNamespace"`
	Cluster          string                  `json:"cluster"`
	ManagerRole      string                  `json:"managerRole"`
	QuotaValidation  *quotaValidationOptions `json:"quotaValidation,omitempty"`
}

func readPlan(path string) (clusterPlan, error) {
	var p clusterPlan
	data, err := os.ReadFile(path)
	if err != nil {
		return p, err
	}
	err = json.Unmarshal(data, &p)
	if err == nil && (p.Cluster == "" || p.ManagerRole != "" && p.ManagerRole != "control-plane") {
		err = fmt.Errorf("invalid cluster plan")
	}
	return p, err
}

func resourceKey(obj *unstructured.Unstructured) string {
	return obj.GetKind() + "/" + obj.GetNamespace() + "/" + obj.GetName()
}

// seedInputs are the three manifests seeding reads: the previous run, the
// proposed run and the chart catalog.
type seedInputs struct {
	old      []*unstructured.Unstructured
	proposed []*unstructured.Unstructured
	catalog  []*unstructured.Unstructured
}

// readSeedInputs loads the three seed manifests in order.
func readSeedInputs(root string) (seedInputs, error) {
	var inputs seedInputs
	var err error
	if inputs.old, err = documents(filepath.Join(root, "baseline.yaml")); err != nil {
		return seedInputs{}, err
	}
	if inputs.proposed, err = documents(filepath.Join(root, "proposed.yaml")); err != nil {
		return seedInputs{}, err
	}
	if inputs.catalog, err = documents(filepath.Join(root, "catalog.yaml")); err != nil {
		return seedInputs{}, err
	}
	return inputs, nil
}

// seedKeysAndNamespaces includes resources from both the proposed manifest and the catalog.
func seedKeysAndNamespaces(proposed, catalog []*unstructured.Unstructured) (map[string]bool, map[string]bool) {
	future := map[string]bool{}
	namespaces := map[string]bool{}
	for _, obj := range append(proposed, catalog...) {
		future[resourceKey(obj)] = true
		if namespace := obj.GetNamespace(); namespace != "" {
			namespaces[namespace] = true
		}
	}
	return future, namespaces
}

// The seed objects can share a namespace that already exists.
func createSeedNamespaces(ctx context.Context, api client.Client, namespaces map[string]bool) error {
	for namespace := range namespaces {
		err := api.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}})
		if err != nil && !apierrors.IsAlreadyExists(err) {
			return err
		}
	}
	return nil
}

// selectSeeds keeps the baseline objects the proposed run still carries,
// with the catalog on top.
func selectSeeds(old []*unstructured.Unstructured, future map[string]bool, catalog []*unstructured.Unstructured) map[string]*unstructured.Unstructured {
	seeds := map[string]*unstructured.Unstructured{}
	for _, obj := range old {
		if supported[obj.GetKind()] && future[resourceKey(obj)] {
			seeds[resourceKey(obj)] = obj
		}
	}
	// Chart-owned defaults provide the same lookup context as the selected release.
	for _, obj := range catalog {
		seeds[resourceKey(obj)] = obj
	}
	return seeds
}

// createSeeds stores each seed under strict schema validation.
func createSeeds(ctx context.Context, api client.Client, seeds map[string]*unstructured.Unstructured) error {
	for _, obj := range seeds {
		if err := api.Create(ctx, obj, client.FieldValidation(metav1.FieldValidationStrict)); err != nil {
			return fmt.Errorf("baseline %s is incompatible with selected CRD schema: %w", resourceKey(obj), err)
		}
	}
	return nil
}

// seedBaseline stores the retained baseline and the chart catalog in the
// private API, so validators read the dependencies the proposed run keeps.
func seedBaseline(ctx context.Context, api client.Client, root string) error {
	inputs, err := readSeedInputs(root)
	if err != nil {
		return err
	}
	future, namespaces := seedKeysAndNamespaces(inputs.proposed, inputs.catalog)
	if err := createSeedNamespaces(ctx, api, namespaces); err != nil {
		return err
	}
	return createSeeds(ctx, api, selectSeeds(inputs.old, future, inputs.catalog))
}

// authoredKindRank orders kinds for probing: registrations and quotas
// first, services and unknown kinds last.
var authoredKindRank = map[string]int{
	"WorkloadCluster": -1, "AcceleratorQuota": -1,
	"RolloutPolicy": 0, "AutoscalerPolicy": 0,
	"ClusterBaseModel": 1, "BaseModel": 1,
	"ClusterServingRuntime": 2, "ServingRuntime": 2,
}

// authoredRank is the probe rank of the kind, last for unknown kinds.
func authoredRank(kind string) int {
	if rank, known := authoredKindRank[kind]; known {
		return rank
	}
	return 3
}

// authoredParentName is the parent the object inherits from: a quota names
// it in its parent reference, any other kind in its annotation.
func authoredParentName(obj *unstructured.Unstructured) string {
	if obj.GetKind() == "AcceleratorQuota" {
		parent, _, _ := unstructured.NestedString(obj.Object, "spec", "parentRef", "name")
		return parent
	}
	return obj.GetAnnotations()["ome.io/inherit-from"]
}

// authoredLookup finds authored objects by their kind key.
type authoredLookup struct {
	byKey map[string]*unstructured.Unstructured
}

// authoredParent resolves the parent object, with a namespaced runtime
// falling back to the cluster runtime of the name.
func (lookup authoredLookup) authoredParent(object *unstructured.Unstructured, parent string) *unstructured.Unstructured {
	kind, namespace := object.GetKind(), object.GetNamespace()
	found := lookup.byKey[kind+"/"+namespace+"/"+parent]
	if found == nil && kind == "ServingRuntime" {
		found = lookup.byKey["ClusterServingRuntime//"+parent]
	}
	return found
}

// inheritanceDepth adds one for each parent it finds. A missing parent adds
// nothing. Revisiting an object adds 100 to the depth so short chains sort first.
func (lookup authoredLookup) inheritanceDepth(object *unstructured.Unstructured, seen map[string]bool) int {
	key := resourceKey(object)
	if seen[key] {
		return 100
	}
	parent := authoredParentName(object)
	if parent == "" {
		return 0
	}
	seen[key] = true
	defer delete(seen, key)
	resolved := lookup.authoredParent(object, parent)
	if resolved == nil {
		return 0
	}
	return 1 + lookup.inheritanceDepth(resolved, seen)
}

// authoredOrder sorts objects so each probe reads its dependencies: by
// kind rank, then chain depth, then the kind key.
func authoredOrder(objects []*unstructured.Unstructured) {
	lookup := authoredLookup{byKey: map[string]*unstructured.Unstructured{}}
	for _, obj := range objects {
		lookup.byKey[resourceKey(obj)] = obj
	}
	sort.SliceStable(objects, func(i, j int) bool {
		a, b := authoredRank(objects[i].GetKind()), authoredRank(objects[j].GetKind())
		if a != b {
			return a < b
		}
		x, y := lookup.inheritanceDepth(objects[i], map[string]bool{}), lookup.inheritanceDepth(objects[j], map[string]bool{})
		if x != y {
			return x < y
		}
		return resourceKey(objects[i]) < resourceKey(objects[j])
	})
}

// A member expects a service webhook. A control plane expects one when the Split plan validator is installed.
func serviceProbesExpectWebhook(ctx context.Context, api client.Client, role string) (bool, error) {
	if role != "control-plane" {
		return true, nil
	}
	return splitPlanValidatorInstalled(ctx, api)
}

// readStoredDependency keeps the version for a later update. A missing object needs a create.
func readStoredDependency(ctx context.Context, api client.Client, proposed *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	stored := &unstructured.Unstructured{}
	stored.SetGroupVersionKind(proposed.GroupVersionKind())
	err := api.Get(ctx, client.ObjectKeyFromObject(proposed), stored)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	return stored, err
}

// expectsAdmissionHook reports whether the probe must reach a webhook:
// registrations never do, services only on a hooked manager.
func expectsAdmissionHook(kind string, hooked bool) bool {
	return kind != "WorkloadCluster" && (kind != "InferenceService" || hooked)
}

// probeAuthoredObject keeps the first lookup for storage. The dry run reads the object again.
func probeAuthoredObject(ctx context.Context, api client.Client, calls *trace, obj *unstructured.Unstructured, cluster string, hooked bool) (result, *unstructured.Unstructured, error) {
	stored, err := readStoredDependency(ctx, api, obj)
	if err != nil {
		return result{}, nil, err
	}
	one, err := probeResource(ctx, api, calls, obj, expectsAdmissionHook(obj.GetKind(), hooked))
	if err != nil {
		return result{}, nil, err
	}
	one.Case = cluster
	return one, stored, nil
}

// storeValidatedDependency stores an accepted dependency in this private
// API server alone, so later service probes read the proposed catalog.
// Refused probes and services leave nothing behind.
func storeValidatedDependency(ctx context.Context, api client.Client, obj, stored *unstructured.Unstructured, one result) error {
	if !one.Passed || obj.GetKind() == "InferenceService" {
		return nil
	}
	var err error
	if stored == nil {
		err = api.Create(ctx, obj)
	} else {
		obj.SetResourceVersion(stored.GetResourceVersion())
		err = api.Update(ctx, obj)
	}
	if err != nil {
		return fmt.Errorf("store validated dependency %s: %w", resourceKey(obj), err)
	}
	return nil
}

func validateAuthored(ctx context.Context, api client.Client, calls *trace, root, role string) ([]result, error) {
	plan, err := readPlan(filepath.Join(root, "plan.json"))
	if err != nil {
		return nil, err
	}
	objects, err := documents(filepath.Join(root, "proposed.yaml"))
	if err != nil {
		return nil, err
	}
	authoredOrder(objects)
	hooked, err := serviceProbesExpectWebhook(ctx, api, role)
	if err != nil {
		return nil, err
	}
	var results []result
	var refused []refusedQuota
	for _, obj := range objects {
		if !supported[obj.GetKind()] {
			continue
		}
		one, stored, err := probeAuthoredObject(ctx, api, calls, obj, plan.Cluster, hooked)
		if err != nil {
			return nil, err
		}
		results = append(results, one)
		if err := storeValidatedDependency(ctx, api, obj, stored, one); err != nil {
			return nil, err
		}
		if obj.GetKind() == "AcceleratorQuota" && !one.Allowed {
			refused = append(refused, refusedQuota{row: len(results) - 1, obj: obj})
		}
	}
	if err := retryRefusedQuotas(ctx, api, calls, plan.Cluster, hooked, results, refused); err != nil {
		return nil, err
	}
	return results, nil
}

// refusedQuota is a quota the webhook refused and the row reporting it.
type refusedQuota struct {
	row int
	obj *unstructured.Unstructured
}

// retryRefusedQuotas probes refused quotas again, round by round, until a
// round admits none. The quota webhook judges one write against the stored
// tree. So when a change moves budget from one sibling to another, the
// growing sibling and its children are refused until the shrinking sibling
// is stored. A GitOps sync applies the same change by retrying. Only the
// quota webhook reads quotas, so the retries change no other answer. Each
// admitted quota is stored and its row replaced. A quota that no round
// admits keeps its last refusal.
func retryRefusedQuotas(ctx context.Context, api client.Client, calls *trace, cluster string, hooked bool, results []result, refused []refusedQuota) error {
	for len(refused) > 0 {
		var still []refusedQuota
		for _, quota := range refused {
			one, stored, err := probeAuthoredObject(ctx, api, calls, quota.obj, cluster, hooked)
			if err != nil {
				return err
			}
			results[quota.row] = one
			if err := storeValidatedDependency(ctx, api, quota.obj, stored, one); err != nil {
				return err
			}
			if !one.Allowed {
				still = append(still, quota)
			}
		}
		if len(still) == len(refused) {
			return nil
		}
		refused = still
	}
	return nil
}
