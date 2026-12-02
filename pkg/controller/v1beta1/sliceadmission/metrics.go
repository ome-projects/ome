package sliceadmission

import (
	"github.com/prometheus/client_golang/prometheus"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

var (
	answersWritten = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "ome_tpu_slice_admission_answers_total",
		Help: "States the controller wrote on its TPU slice admission check of a Kueue workload, by state: Pending, Ready or Retry. An answer that repeats the stored state and message is not written and not counted.",
	}, []string{"state"})

	readySeconds = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name: "ome_tpu_slice_admission_ready_seconds",
		Help: "Seconds from Kueue reserving a workload's quota to the controller answering Ready on its TPU slice admission check. A workload whose pods need no slice is answered without a reservation and is not observed.",
		// OME's readiness buckets: one second to a little over four hours.
		Buckets: prometheus.ExponentialBuckets(1, 2, 15),
	})
)

func init() {
	ctrlmetrics.Registry.MustRegister(answersWritten, readySeconds)
	for _, s := range []kueue.CheckState{kueue.CheckStatePending, kueue.CheckStateReady, kueue.CheckStateRetry} {
		answersWritten.WithLabelValues(string(s))
	}
}
