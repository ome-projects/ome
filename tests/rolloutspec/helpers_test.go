package rolloutspec

import (
	"os"
	"path/filepath"
	"testing"
)

// writeBelow writes one file under root, creating its directory.
func writeBelow(t *testing.T, root, rel, content string) {
	t.Helper()
	path := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("%v", err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("%v", err)
	}
}

// writeTree writes a small repository tree for the check to read.
func writeTree(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	if _, exists := files[trafficExceptionsFile]; !exists {
		writeBelow(t, root, trafficExceptionsFile, trafficExceptionsHead)
	}
	for rel, content := range files {
		path := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatalf("%v", err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatalf("%v", err)
		}
	}
	return root
}

const trafficExceptionsHead = "# excused traffic findings\nwalk\tkind\tfinding\treason\tdecision\n"
