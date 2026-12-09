// The gen-pd-batch family's rows of the table, written from the walks' facts.

package replay_test

// Each side rolls alone to the pushed revision and settles; the retarget
// walks end on version 1 with every Instance serving.
var rollEndScenariosGenPdBatch = []string{
	"gen-pd-batch-prefill-six-recreate-three-at-a-time-fast",
	"gen-pd-batch-prefill-six-recreate-three-at-a-time-slow",
	"gen-pd-batch-prefill-six-recreate-two-at-a-time-fast",
	"gen-pd-batch-prefill-six-recreate-two-at-a-time-slow",
	"gen-pd-batch-prefill-eight-recreate-three-at-a-time-fast",
	"gen-pd-batch-prefill-eight-recreate-three-at-a-time-slow",
	"gen-pd-batch-decode-two-recreate-one-at-a-time-fast",
	"gen-pd-batch-decode-two-recreate-one-at-a-time-slow",
	"gen-pd-batch-decode-four-recreate-one-at-a-time-fast",
	"gen-pd-batch-decode-four-recreate-one-at-a-time-slow",
	"gen-pd-batch-prefill-six-recreate-three-at-a-time-fast-rollback",
	"gen-pd-batch-decode-two-recreate-one-at-a-time-slow-rollback",
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenPdBatch...)
}
