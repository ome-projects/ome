package inferencereplica

import (
	"go/ast"
	"testing"

	"github.com/google/go-cmp/cmp"
	"golang.org/x/tools/go/packages"
)

// The manager's pod cache omits tolerations. Its scheduling readers use
// templates. The replay scheduler reads whole pods from its fake cluster.
func TestPodTolerationsAreReadFromTemplates(t *testing.T) {
	want := map[string]int{
		"pkg/controller/v1beta1/benchmark/controller.go BenchmarkJobReconciler.applyPodOverrides": 1,
		"pkg/controller/v1beta1/sliceprovision/hosts.go tolerated":                                1,
		"pkg/controller/v1beta1/workload/replay/nodes.go driver.nodePlacementProblem":             1,
		"pkg/placement/capacity/runtimeclass.go applyScheduling":                                  2,
	}
	got := map[string]int{}
	loadStatusInventory(t).eachProductionFile(func(pkg *packages.Package, file *ast.File, path string) {
		var parents map[ast.Node]ast.Node
		for node := range ast.Preorder(file) {
			selector, ok := node.(*ast.SelectorExpr)
			if !ok || selector.Sel.Name != "Tolerations" {
				continue
			}
			field := pkg.TypesInfo.Uses[selector.Sel]
			if field == nil || field.Pkg() == nil || field.Pkg().Path() != "k8s.io/api/core/v1" {
				continue
			}
			if parents == nil {
				parents = parentMap(file)
			}
			if selectorAccessKind(selector, parents) != "write" {
				got[path+" "+enclosingFunction(file, selector.Pos())]++
			}
		}
	})
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("check the source of each pod whose tolerations are read (-want +got):\n%s", diff)
	}
}
