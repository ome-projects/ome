package placement

import (
	"flag"
	"strings"
	"testing"

	"github.com/go-logr/logr/funcr"
	"k8s.io/klog/v2"
)

func TestReadSplitCapacityMatchesMembersInReadOrder(t *testing.T) {
	state := klog.CaptureState()
	t.Cleanup(state.Restore)
	flags := flag.NewFlagSet("capacity", flag.ContinueOnError)
	klog.InitFlags(flags)
	if err := flags.Set("v", "10"); err != nil {
		t.Fatal(err)
	}
	var labelMessages int
	klog.SetLogger(funcr.New(func(_, message string) {
		if strings.Contains(message, "nonnumeric") {
			labelMessages++
		}
	}, funcr.Options{Verbosity: 10}))

	fixture := newCapacityProviderFixture(t)
	fixture.source.Spec.Placement.ClusterAffinity = testAffinity("size>1")
	members := fixture.clusters[:2]
	members[0].Labels = map[string]string{"size": "2"}
	members[1].Labels = map[string]string{"size": "nonnumeric"}
	identity := members[0].UID
	members[0].UID = "replacement"
	samples, err := fixture.r.readSplitCapacity(t.Context(), fixture.source, members, fixture.clock.Now())
	if err == nil || samples != nil || labelMessages != 0 {
		t.Fatalf("first member refused: samples %v, error %v, later label messages %d", samples, err, labelMessages)
	}

	members[0].UID = identity
	samples, err = fixture.r.readSplitCapacity(t.Context(), fixture.source, members, fixture.clock.Now())
	if err != nil || len(samples) != 1 || labelMessages != 1 {
		t.Fatalf("first member accepted: samples %v, error %v, later label messages %d", samples, err, labelMessages)
	}
}
