package testetcd

import (
	"bytes"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"os/exec"
	"path"
	"strconv"
	"strings"
	"testing"
)

func TestServerUsesTheTimingSetForItsProcess(t *testing.T) {
	want := map[string]string{"ETCD_HEARTBEAT_INTERVAL": "500", "ETCD_ELECTION_TIMEOUT": "5000"}
	for key := range want {
		t.Setenv(key, "")
	}
	if err := SetEnvironment(); err != nil {
		t.Fatal(err)
	}
	for key, value := range want {
		if got := os.Getenv(key); got != value {
			t.Errorf("%s = %q, want %q", key, got, value)
		}
	}
	SetFlags(func(flag, value string) { t.Errorf("etcd already reads %s=%s from its environment", flag, value) })
}

// A suite can set the timing before any other work in TestMain. Other tests must build
// each server through a shared-host helper so a new test gets the same settings.
func TestControlPlanesUseSharedEtcdTiming(t *testing.T) {
	const repo = "../../../.."
	root := os.DirFS(repo)
	if _, err := fs.Stat(root, ".git"); os.IsNotExist(err) {
		t.Skip("checking repository source requires a checkout")
	}
	paths, err := exec.Command("git", "-C", repo, "ls-files", "-z", "--", "*.go").Output()
	if err != nil {
		t.Fatal(err)
	}
	names := strings.Split(strings.TrimSuffix(string(paths), "\x00"), "\x00")
	tested := map[string]bool{}
	for _, name := range names {
		if strings.HasSuffix(name, "_test.go") {
			tested[path.Dir(name)] = true
		}
	}
	configured := map[string]bool{}
	var unchecked []token.Position
	for _, name := range names {
		if skipSource(name) {
			continue
		}
		positions := token.NewFileSet()
		file, err := parseEnvtestFile(root, name, positions, tested[path.Dir(name)])
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if file == nil {
			continue
		}
		imports := importPaths(file)
		imports[""] = "sigs.k8s.io/ome/" + path.Dir(name)
		if strings.HasSuffix(name, "_test.go") && configuresSuite(file, imports) {
			configured[path.Dir(name)] = true
		}
		for _, pos := range rawEnvironments(file, imports, positions) {
			if file.Name.Name != "main" && !strings.HasSuffix(name, "_test.go") {
				t.Errorf("%s builds a server that callers can start without shared etcd settings", pos)
			} else {
				unchecked = append(unchecked, pos)
			}
		}
	}
	for _, pos := range unchecked {
		if !configured[path.Dir(pos.Filename)] {
			t.Errorf("%s builds an envtest server outside ForBusyHosts or StartOnBusyHost", pos)
		}
	}
}

func skipSource(name string) bool {
	for _, dir := range strings.Split(path.Dir(name), "/") {
		if (dir != "." && strings.HasPrefix(dir, ".")) || dir == "bin" || dir == "vendor" || dir == "testdata" {
			return true
		}
	}
	return name == ""
}

func configuresSuite(file *ast.File, imports map[string]string) bool {
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if ok && fn.Recv == nil && fn.Name.Name == "TestMain" && setsEtcdEnvironment(fn, imports) {
			return true
		}
	}
	return false
}

func parseEnvtestFile(root fs.FS, name string, positions *token.FileSet, hasTests bool) (*ast.File, error) {
	data, err := fs.ReadFile(root, name)
	if err != nil {
		return nil, err
	}
	if !bytes.Contains(data, []byte("/pkg/envtest")) && !bytes.Contains(data, []byte("/testetcd")) {
		return nil, nil
	}
	file, err := parser.ParseFile(positions, name, data, parser.SkipObjectResolution)
	if err != nil {
		return nil, err
	}
	if file.Name.Name == "main" && !strings.HasSuffix(name, "_test.go") && !hasTests {
		return nil, nil
	}
	return file, nil
}

func importPaths(file *ast.File) map[string]string {
	imports := map[string]string{}
	for _, spec := range file.Imports {
		p, _ := strconv.Unquote(spec.Path.Value)
		name := path.Base(p)
		if spec.Name != nil {
			name = spec.Name.Name
		}
		imports[name] = p
	}
	return imports
}

func importedName(expr ast.Expr, imports map[string]string) (string, string) {
	if id, ok := expr.(*ast.Ident); ok {
		if p := imports["."]; p == "sigs.k8s.io/controller-runtime/pkg/envtest" && id.Name == "Environment" {
			return p, id.Name
		}
		return imports[""], id.Name
	}
	sel, ok := expr.(*ast.SelectorExpr)
	if !ok {
		return "", ""
	}
	id, ok := sel.X.(*ast.Ident)
	if !ok {
		return "", ""
	}
	return imports[id.Name], sel.Sel.Name
}

func setsEtcdEnvironment(fn *ast.FuncDecl, imports map[string]string) bool {
	if fn.Body == nil || len(fn.Body.List) == 0 {
		return false
	}
	first, ok := fn.Body.List[0].(*ast.IfStmt)
	if !ok {
		return false
	}
	assign, ok := first.Init.(*ast.AssignStmt)
	if !ok || len(assign.Rhs) != 1 {
		return false
	}
	call, ok := assign.Rhs[0].(*ast.CallExpr)
	if !ok {
		return false
	}
	p, name := importedName(call.Fun, imports)
	return strings.HasSuffix(p, "/testetcd") && name == "SetEnvironment"
}

func rawEnvironments(file *ast.File, imports map[string]string, positions *token.FileSet) []token.Position {
	var raw []token.Position
	ast.Inspect(file, func(n ast.Node) bool {
		var typ ast.Expr
		switch node := n.(type) {
		case *ast.CompositeLit:
			typ = node.Type
		case *ast.ValueSpec:
			typ = node.Type
		case *ast.CallExpr:
			p, name := importedName(node.Fun, imports)
			if p == "sigs.k8s.io/ome/pkg/utils/testing" && (name == "ForBusyHosts" || name == "StartOnBusyHost") {
				return false
			}
			if id, ok := node.Fun.(*ast.Ident); ok && id.Name == "new" && len(node.Args) == 1 {
				typ = node.Args[0]
			}
		}
		if p, name := importedName(typ, imports); p == "sigs.k8s.io/controller-runtime/pkg/envtest" && name == "Environment" {
			raw = append(raw, positions.Position(n.Pos()))
		}
		return true
	})
	return raw
}
