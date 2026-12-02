package coordination

import (
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"path/filepath"
	"strings"
	"testing"
)

// TestPackageTestScheduling keeps process-wide measurements separate and lets independent tests run together.
func TestPackageTestScheduling(t *testing.T) {
	t.Parallel()
	files, err := filepath.Glob("*_test.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range files {
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range file.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok && fn.Recv == nil {
				checkTestSchedule(t, fn)
			}
		}
	}
}

func checkTestSchedule(t *testing.T, fn *ast.FuncDecl) {
	t.Helper()
	name := fn.Name.Name
	switch {
	case name == "huntExplore" || name == "seqExplore":
		grouped := callsInTest(fn, "RunConfigurations") || callsInTest(fn, "coordination.RunConfigurations") || (callsInTest(fn, "t.Run") && callsInTest(fn, "t.Parallel"))
		if !grouped {
			t.Errorf("%s runs its configurations serially", name)
		}
	case strings.HasPrefix(name, "Test") && name != "TestMain":
		parallel := startsInParallel(fn)
		if callsInTest(fn, "allocbudget.Open") {
			if parallel {
				t.Errorf("%s measures process-wide allocations in parallel", name)
			}
		} else if !parallel {
			t.Errorf("%s runs serially", name)
		}
	}
}

func callsInTest(fn *ast.FuncDecl, name string) bool {
	found := false
	ast.Inspect(fn.Body, func(node ast.Node) bool {
		if call, ok := node.(*ast.CallExpr); ok && types.ExprString(call.Fun) == name {
			found = true
		}
		return !found
	})
	return found
}

func startsInParallel(fn *ast.FuncDecl) bool {
	if len(fn.Body.List) == 0 {
		return false
	}
	expr, ok := fn.Body.List[0].(*ast.ExprStmt)
	if !ok {
		return false
	}
	call, ok := expr.X.(*ast.CallExpr)
	if !ok || len(fn.Type.Params.List) != 1 || len(fn.Type.Params.List[0].Names) != 1 {
		return false
	}
	return types.ExprString(call.Fun) == fn.Type.Params.List[0].Names[0].Name+".Parallel"
}
