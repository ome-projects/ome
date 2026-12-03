package testing

import (
	"os"
	"slices"
	"strings"
)

// TempDir will return a temporary directory and a closer func for deleting
// the directory tree.
func TempDir() (string, func(), error) {
	tmp, err := os.MkdirTemp("", "")
	if err != nil {
		return "", nil, err
	}
	return tmp, func() { _ = os.RemoveAll(tmp) }, nil
}

// TempFile will return a temporary file and a closer func for the file.
func TempFile() (*os.File, func(), error) {
	tmp, err := os.CreateTemp("", "")
	if err != nil {
		return nil, nil, err
	}
	return tmp, func() { _ = os.Remove(tmp.Name()) }, nil
}

// Combinations picks one word from each space-separated list of test values.
func Combinations(dimensions ...string) [][]string {
	rows := [][]string{{}}
	for _, dimension := range dimensions {
		values := strings.Fields(dimension)
		next := make([][]string, 0, len(rows)*len(values))
		for _, row := range rows {
			for _, value := range values {
				next = append(next, append(slices.Clone(row), value))
			}
		}
		rows = next
	}
	return rows
}
