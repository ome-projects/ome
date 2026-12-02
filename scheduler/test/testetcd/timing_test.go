package testetcd

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestModuleTimingCopiesMatch(t *testing.T) {
	root := filepath.Join("..", "..", "..")
	if _, err := os.Stat(filepath.Join(root, ".git")); os.IsNotExist(err) {
		t.Skip("comparing module sources requires a repository checkout")
	}
	want, err := os.ReadFile(filepath.Join(root, "pkg", "utils", "testing", "testetcd", "timing.go"))
	if err != nil {
		t.Fatal(err)
	}
	paths, err := exec.Command("git", "-C", root, "ls-files", "-z", "--", ":(glob)**/test/testetcd/timing.go").Output()
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range strings.Split(strings.TrimSuffix(string(paths), "\x00"), "\x00") {
		if name == "" {
			continue
		}
		file := filepath.Join(root, name)
		info, err := os.Lstat(file)
		if err != nil || !info.Mode().IsRegular() {
			t.Errorf("%s must be a regular file in its Go module", name)
			continue
		}
		got, err := os.ReadFile(file)
		if err != nil || !bytes.Equal(got, want) {
			t.Errorf("%s must match the shared etcd settings", name)
		}
	}
}
