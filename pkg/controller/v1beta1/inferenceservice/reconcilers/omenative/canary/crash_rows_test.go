package canary

import (
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

// pairingPod is a live pod of one revision with the index its name spells.
func pairingPod(name, hash string) *corev1.Pod {
	return canaryPod("serving", "chat-model", "engine", hash, name)
}

// pairingRows are Instance rows at the given indexes; only the indexes
// matter here.
func pairingRows(indexes ...int32) []v1beta1.OMENativeInstanceStatus {
	out := make([]v1beta1.OMENativeInstanceStatus, len(indexes))
	for i, index := range indexes {
		out[i] = v1beta1.OMENativeInstanceStatus{Index: index}
	}
	return out
}

// pairingCase is one layout of rows and pods with the pairing it must give:
// wantN pairs by identity when set, else want pairs by presence.
type pairingCase struct {
	name  string
	hash  string
	rows  []v1beta1.OMENativeInstanceStatus
	pods  []*corev1.Pod
	want  []*v1beta1.OMENativeInstanceStatus
	wantN int
}

// pairingCases are the layouts: rows in order, past, out of order,
// repeated, missing and absent, and pods off the target.
func pairingCases(target, other string) []pairingCase {
	return []pairingCase{
		{
			name: "rows in order meet by position",
			hash: target, rows: pairingRows(0, 1, 2),
			pods: []*corev1.Pod{pairingPod("pod-0", target), pairingPod("pod-1", target), pairingPod("pod-2", target)},
			want: nil, wantN: 3,
		},
		{
			name: "a pod past the rows meets none",
			hash: target, rows: pairingRows(0, 1, 2),
			pods: []*corev1.Pod{pairingPod("pod-5", target)},
			want: []*v1beta1.OMENativeInstanceStatus{nil},
		},
		{
			name: "rows out of order meet by map",
			hash: target, rows: pairingRows(2, 0, 1),
			pods: []*corev1.Pod{pairingPod("pod-0", target), pairingPod("pod-1", target), pairingPod("pod-2", target)},
			want: nil, wantN: 3,
		},
		{
			name: "a repeated index meets the last row",
			hash: target, rows: pairingRows(1, 1, 0),
			pods: []*corev1.Pod{pairingPod("pod-1", target)},
			want: nil, wantN: 1,
		},
		{
			name: "a missing index meets none",
			hash: target, rows: pairingRows(0, 2),
			pods: []*corev1.Pod{pairingPod("pod-1", target), pairingPod("pod-2", target)},
			want: nil, wantN: 2,
		},
		{
			name: "no rows meet none",
			hash: target, rows: nil,
			pods: []*corev1.Pod{pairingPod("pod-0", target)},
			want: []*v1beta1.OMENativeInstanceStatus{nil},
		},
		{
			name: "no target reads nothing",
			pods: []*corev1.Pod{pairingPod("pod-0", target)},
			want: nil,
		},
		{
			name: "a pod off the target is skipped",
			hash: target, rows: pairingRows(0),
			pods: []*corev1.Pod{pairingPod("pod-0", other)},
			want: nil,
		},
	}
}

// Every live pod of the member's target revision meets its Instance row:
// the row at its position when the rows sit in index order, else the map's
// answer for it. A pod whose Instance has no row meets none; a pod off the
// target, without an index, or in a terminal phase is not read.
func TestCanaryPodRows_PairsPodsWithTheirRowsInAnyOrder(t *testing.T) {
	t.Parallel()
	const target, other = "target-hash", "other-hash"
	for _, tc := range pairingCases(target, other) {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := canaryPodRows(observedCanaryRevisions{targetHash: tc.hash, rows: tc.rows}, tc.pods)
			if tc.wantN > 0 {
				checkPairingIdentities(t, tc.rows, got, tc.wantN)
				return
			}
			checkPairingCount(t, got, len(tc.want))
			for i, member := range got {
				if (member.row == nil) != (tc.want[i] == nil) {
					t.Errorf("pod %d meets row %v, want %v", i, rowIndex(member.row), rowIndex(tc.want[i]))
				}
			}
		})
	}
	negative := pairingPod("pod-1", target)
	negative.Labels[query.LabelInstanceIdx] = "-1"
	got := canaryPodRows(observedCanaryRevisions{targetHash: target, rows: pairingRows(0, 1)}, []*corev1.Pod{negative})
	checkPairingCount(t, got, 1)
	if got[0].row != nil {
		t.Fatalf("a negative index meets row %v, want none", rowIndex(got[0].row))
	}
	terminal := pairingPod("pod-0", target)
	terminal.Status.Phase = corev1.PodSucceeded
	if got := canaryPodRows(observedCanaryRevisions{targetHash: target, rows: pairingRows(0)}, []*corev1.Pod{terminal}); len(got) != 0 {
		t.Fatalf("a terminal pod is paired, want it skipped")
	}
	unindexed := pairingPod("pod-x", target)
	delete(unindexed.Labels, query.LabelInstanceIdx)
	if got := canaryPodRows(observedCanaryRevisions{targetHash: target, rows: pairingRows(0)}, []*corev1.Pod{unindexed}); len(got) != 0 {
		t.Fatalf("a pod without an index is paired, want it skipped")
	}
}

// rowIndex is the index a paired row carries, or -1 for none.
func rowIndex(row *v1beta1.OMENativeInstanceStatus) int32 {
	if row == nil {
		return -1
	}
	return row.Index
}

// checkPairingCount holds the count of paired pods.
func checkPairingCount(t *testing.T, got []canaryPodRow, want int) {
	t.Helper()
	if len(got) != want {
		t.Fatalf("paired %d pods, want %d", len(got), want)
	}
}

// checkPairingIdentities holds that every paired pod meets the last row
// carrying its index, or none when no row does.
func checkPairingIdentities(t *testing.T, rows []v1beta1.OMENativeInstanceStatus, got []canaryPodRow, want int) {
	t.Helper()
	checkPairingCount(t, got, want)
	for _, member := range got {
		index, ok := query.InstanceIdxFromLabels(member.pod)
		if !ok {
			t.Fatalf("pod %s carries no index", member.pod.Name)
		}
		var want *v1beta1.OMENativeInstanceStatus
		for i := range rows {
			if rows[i].Index == index {
				want = &rows[i]
			}
		}
		if member.row != want {
			t.Errorf("pod %s meets row %v, want %v", member.pod.Name, rowIndex(member.row), rowIndex(want))
		}
	}
}

func TestCanaryPodRows_ReservesRoomOnlyForTargetPods(t *testing.T) {
	pods := []*corev1.Pod{pairingPod("pod-0", "old"), pairingPod("pod-1", "old")}
	observed := observedCanaryRevisions{targetHash: "new", rows: pairingRows(0, 1)}
	if pairs := canaryPodRows(observed, pods); pairs != nil {
		t.Fatalf("reserved room for %d pairs before any target pod appeared", cap(pairs))
	}
	pods[1] = pairingPod("pod-1", "new")
	observed.targetPods = 1
	pairs := canaryPodRows(observed, pods)
	if len(pairs) != 1 || cap(pairs) != 1 || pairs[0].pod != pods[1] {
		t.Fatalf("paired %v with room for %d pods, want only %s", pairs, cap(pairs), pods[1].Name)
	}
}
