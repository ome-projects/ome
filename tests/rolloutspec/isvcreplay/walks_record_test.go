package isvcreplay_test

import (
	"bytes"
	"os"
	"path"
	"slices"
	"strings"
	"testing"
)

// A walks record is a text file: comment lines, one line of column names,
// then one line per walk and finding, in field order. Twin walks keep
// their lines of each record in a file of the same name in their own
// folder, and their names start with that folder's name.

// twinRecordFile names the file that keeps the twin walks' lines of a
// record. It is nil when the package has no twin walk.
var twinRecordFile func(name string) string

// twinWalkOfTheLane says whether a name is a twin walk of the lane. It is
// nil when the package has none.
var twinWalkOfTheLane func(name string) bool

// isTwinWalk says whether a name is a twin walk of the lane.
func isTwinWalk(name string) bool {
	return twinWalkOfTheLane != nil && twinWalkOfTheLane(name)
}

// twinTwoSidesLines and twinBatchOrderLines return the lines the two-sides
// readings and the batch-order reading write for the twin walks. They are
// nil when the package has none.
var (
	twinTwoSidesLines   func(t *testing.T) []twoSidesLine
	twinBatchOrderLines func(t *testing.T, tally *batchOrderTally) []batchOrderLine
)

// readWalksRecord returns a record with the lines of the twin walks
// merged in, in the order one file would hold them.
func readWalksRecord(name string) ([]byte, error) {
	data, err := os.ReadFile(name)
	if err != nil || twinRecordFile == nil {
		return data, err
	}
	twins, err := os.ReadFile(twinRecordFile(name))
	if err != nil {
		return data, err
	}
	head, rows := splitWalksRecord(data)
	_, twinRows := splitWalksRecord(twins)
	return joinWalksRecord(head, append(rows, twinRows...)), nil
}

// writeWalksRecord writes a rendered record. The lines of the twin walks
// go to their own file under the same comment and column names.
func writeWalksRecord(name string, rendered []byte) error {
	if twinRecordFile == nil {
		return os.WriteFile(name, rendered, 0o644)
	}
	twinFile := twinRecordFile(name)
	prefix := path.Dir(twinFile) + "/"
	head, rows := splitWalksRecord(rendered)
	var own, twins []string
	for _, row := range rows {
		if strings.HasPrefix(row, prefix) {
			twins = append(twins, row)
		} else {
			own = append(own, row)
		}
	}
	if err := os.WriteFile(name, joinWalksRecord(head, own), 0o644); err != nil {
		return err
	}
	return os.WriteFile(twinFile, joinWalksRecord(head, twins), 0o644)
}

// splitWalksRecord cuts a record after its line of column names: the head
// with that line, and the lines of the walks.
func splitWalksRecord(data []byte) (head string, rows []string) {
	lines := strings.SplitAfter(string(data), "\n")
	for i, line := range lines {
		if !strings.HasPrefix(line, "#") {
			head = strings.Join(lines[:i+1], "")
			lines = lines[i+1:]
			break
		}
	}
	for _, line := range lines {
		if line != "" {
			rows = append(rows, line)
		}
	}
	return head, rows
}

func joinWalksRecord(head string, rows []string) []byte {
	slices.SortFunc(rows, func(a, b string) int {
		return slices.Compare(strings.Split(strings.TrimSuffix(a, "\n"), "\t"), strings.Split(strings.TrimSuffix(b, "\n"), "\t"))
	})
	var b bytes.Buffer
	b.WriteString(head)
	for _, row := range rows {
		b.WriteString(row)
	}
	return b.Bytes()
}
