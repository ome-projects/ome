package config

import (
	"os"
	"sort"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"
)

// rbacRule is the slice of a PolicyRule the parity check compares.
type rbacRule struct {
	APIGroups []string `json:"apiGroups"`
	Resources []string `json:"resources"`
	Verbs     []string `json:"verbs"`
}

// grants flattens the named kind's rules into group/resource:verb keys.
// Lines carrying Helm template directives are dropped first: in these
// manifests they hold only labels, namespaces, the enabled guard and
// resourceNames — never a group, resource or verb — so what remains is plain
// YAML with every grant intact.
func grants(t *testing.T, path, kind string) map[string]bool {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var lines []string
	for _, line := range strings.Split(string(raw), "\n") {
		if !strings.Contains(line, "{{") {
			lines = append(lines, line)
		}
	}
	out := map[string]bool{}
	found := false
	for _, part := range strings.Split(strings.Join(lines, "\n"), "\n---") {
		var obj struct {
			Kind  string     `json:"kind"`
			Rules []rbacRule `json:"rules"`
		}
		if err := yaml.Unmarshal([]byte(part), &obj); err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		if obj.Kind != kind {
			continue
		}
		found = true
		for _, r := range obj.Rules {
			for _, group := range r.APIGroups {
				for _, resource := range r.Resources {
					for _, verb := range r.Verbs {
						out[group+"/"+resource+":"+verb] = true
					}
				}
			}
		}
	}
	if !found {
		t.Fatalf("%s: no %s document", path, kind)
	}
	return out
}

// TestChartRBACMatchesKustomize keeps the two install paths granting the same
// permissions. The chart and config/alfred are maintained separately, so a
// change that needs a new read can update one and not the other — and the
// binary then fails RBAC only when installed the other way.
func TestChartRBACMatchesKustomize(t *testing.T) {
	const chart = "../../../charts/ome-alfred/templates/rbac.yaml"
	for kind, kustomize := range map[string]string{
		"ClusterRole": "../../../config/alfred/clusterrole.yaml",
		"Role":        "../../../config/alfred/role.yaml",
	} {
		t.Run(kind, func(t *testing.T) {
			want := grants(t, kustomize, kind)
			got := grants(t, chart, kind)
			var missing, extra []string
			for key := range want {
				if !got[key] {
					missing = append(missing, key)
				}
			}
			for key := range got {
				if !want[key] {
					extra = append(extra, key)
				}
			}
			sort.Strings(missing)
			sort.Strings(extra)
			if len(missing) > 0 || len(extra) > 0 {
				t.Fatalf("chart %s drifted from %s\n  missing from chart: %v\n  only in chart:      %v",
					kind, kustomize, missing, extra)
			}
		})
	}
}

func TestPredictionRBACIsReadOnly(t *testing.T) {
	for _, path := range []string{"../../../config/alfred/clusterrole.yaml", "../../../charts/ome-alfred/templates/rbac.yaml"} {
		got := grants(t, path, "ClusterRole")
		for _, resource := range []string{"/namespaces", "/services", "/replicationcontrollers", "apps/replicasets", "apps/statefulsets", "scheduling.x-k8s.io/podgroups"} {
			if !got[resource+":list"] {
				t.Errorf("%s: missing %s list", path, resource)
			}
			for _, verb := range []string{"create", "update", "patch", "delete", "deletecollection"} {
				if got[resource+":"+verb] {
					t.Errorf("%s: prediction must not grant %s %s", path, resource, verb)
				}
			}
		}
	}
}

// TestKueueRBACIsReadOnly keeps the TPU quota check's reads, Kueue's queues
// and flavors, the revisions Instances run and the RuntimeClasses their
// templates name, in the main ClusterRole of both install paths, and
// read-only.
func TestKueueRBACIsReadOnly(t *testing.T) {
	for _, path := range []string{"../../../config/alfred/clusterrole.yaml", "../../../charts/ome-alfred/templates/rbac.yaml"} {
		got := grants(t, path, "ClusterRole")
		for key, verb := range map[string]string{
			"kueue.x-k8s.io/clusterqueues":   "list",
			"kueue.x-k8s.io/localqueues":     "list",
			"kueue.x-k8s.io/cohorts":         "list",
			"kueue.x-k8s.io/resourceflavors": "list",
			"apps/controllerrevisions":       "get",
			"node.k8s.io/runtimeclasses":     "get",
		} {
			if !got[key+":"+verb] {
				t.Errorf("%s: missing %s %s", path, key, verb)
			}
			for _, write := range []string{"create", "update", "patch", "delete", "deletecollection"} {
				if got[key+":"+write] {
					t.Errorf("%s: the quota check must not grant %s %s", path, write, key)
				}
			}
		}
	}
}

// TestMaintenanceCordonRBACMatchesAndStaysNarrow keeps the opt-in cordon grant
// identical across the chart and Kustomize paths, and limited to reading and
// patching nodes: the cordon writes spec.unschedulable and nothing else.
func TestMaintenanceCordonRBACMatchesAndStaysNarrow(t *testing.T) {
	chart := grants(t, "../../../charts/ome-alfred/templates/maintenance-cordon-rbac.yaml", "ClusterRole")
	kustomize := grants(t, "../../../config/alfred/maintenance-cordon/rbac.yaml", "ClusterRole")
	want := map[string]bool{"/nodes:get": true, "/nodes:patch": true}
	for name, got := range map[string]map[string]bool{"chart": chart, "kustomize": kustomize} {
		if len(got) != len(want) {
			t.Errorf("%s cordon grants = %v, want exactly %v", name, got, want)
			continue
		}
		for key := range want {
			if !got[key] {
				t.Errorf("%s cordon grants = %v, want exactly %v", name, got, want)
			}
		}
	}
}

// TestDefragmentationFenceRBACMatchesAndStaysNarrow keeps the fence opt-in to
// node get and patch, identical in both install paths. The grant covers every
// node: a resourceNames list would leave TPU nodes the fencer cannot cordon,
// or cannot uncordon once it has cordoned them.
func TestDefragmentationFenceRBACMatchesAndStaysNarrow(t *testing.T) {
	const chartPath = "../../../charts/ome-alfred/templates/defragmentation-fence-rbac.yaml"
	const kustomizePath = "../../../config/alfred/defragmentation-fence/rbac.yaml"
	for _, path := range []string{chartPath, kustomizePath} {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(raw), "resourceNames") {
			t.Errorf("%s: the fence role must not restrict resourceNames", path)
		}
	}
	chart := grants(t, chartPath, "ClusterRole")
	kustomize := grants(t, kustomizePath, "ClusterRole")
	want := map[string]bool{"/nodes:get": true, "/nodes:patch": true}
	for name, got := range map[string]map[string]bool{"chart": chart, "kustomize": kustomize} {
		if len(got) != len(want) {
			t.Errorf("%s fence grants = %v, want exactly %v", name, got, want)
			continue
		}
		for key := range want {
			if !got[key] {
				t.Errorf("%s fence grants = %v, want exactly %v", name, got, want)
			}
		}
	}
}
