package rolloutspec

const (
	podOnEarlierVersionReading = "H superseded-pod"
	noReportedProgressReading  = "U no-silent-stall"
)

// Readings names every reading: one rule that a test checks on every step
// of a rollout. A letter key is a rule that holds for every rollout, written
// as its letter and then its kind. A bare key is a check on the end of one
// rollout, named by what the check says. Each value says what a broken
// reading shows. A name outside this table is refused wherever a reading is
// named.
var Readings = map[string]string{
	"A undecodable-status":          "status truth: an Instance's status row cannot be decoded",
	"A ready-without-pods":          "status truth: a status row counts Ready pods that do not exist",
	"A failed-while-serving":        "status truth: a status row says Failed while the Instance serves",
	"A serving-count-drift":         "status truth: a status row's serving count is off the pods of its Instance",
	"A serving-count-restarting":    "status truth: a settled Restarting row counts serving pods the field leaves out",
	"B missing-endpoint":            "a pod that is Ready and serving is absent from the Ready endpoints of its version's Service",
	"B published-ready-endpoint":    "a pod that the version's Service selects is absent from the ready endpoints published for it",
	"B stale-endpoint":              "a routing endpoint still lists a pod that was deleted",
	"D partial-gang":                "gang scheduling: a gang ran with part of its pods placed",
	"D pod-group-label":             "gang scheduling: a gang pod carries the wrong PodGroup label",
	"D pod-group-minmember":         "gang scheduling: a PodGroup's minMember is not the gang's size",
	"D pod-group-missing":           "gang scheduling: a gang pod has no PodGroup",
	"D scheduler-name":              "gang scheduling: a gang pod names the wrong scheduler",
	"F label-template-mismatch":     "label truth: a pod's labels differ from its template's",
	"G ready-not-serving":           "a Ready pod is not among the serving endpoints",
	"H superseded-instance":         "the roll says done while an Instance's row still records another version",
	podOnEarlierVersionReading:      "the roll says done while a pod still carries another version's label",
	"I deadline-without-reason":     "operation progress: a step's deadline passed with no reason reported",
	"I hold-names-gone-instance":    "operation progress: a hold names an Instance with no row and no pod",
	"I holds-wait-on-each-other":    "operation progress: two holds wait on each other",
	"I hold-without-way-out":        "operation progress: a hold stood with no way out",
	"I operation-without-pods":      "operation progress: an operation stood open on an Instance with no pods",
	"I operation-without-progress":  "operation progress: an operation stood open and made no progress",
	"I parked-without-reason":       "operation progress: a step with no deadline reported no reason",
	"I retry-never-came":            "operation progress: a retry the status promised never came",
	"I terminating-outlives-policy": "operation progress: a terminating pod outlived its policy's grace",
	"J auto-recover":                "the engine recovered an Instance its policy says it must not",
	"K node-exclusion":              "a node was excluded with no fault on it",
	"L pairable-capacity":           "the pairable capacity fell under the case's minimum",
	"M traffic-backed":              "the traffic table names a version with no pod behind it",
	"N ratio-lockstep":              "one side's lead on the new version passed the tolerance plus one step",
	"N stale-reference":             "a Ratio hold is measured against counts the spec no longer asks for",
	"O batch-order":                 "a batch went down in another order than the plan's",
	"P version-ratio":               "a version's prefill:decode ratio is off the fleet's by more than one Instance",
	"Q attempt-churn":               "more attempts opened than the retries the status named",
	"R closed-run-stays-closed":     "a closed rollout run reopened",
	"S deadline-kept":               "a deadline the status named was not kept",
	"T stranded-partner":            "a version's side had no partner of its own within the start window",
	noReportedProgressReading:       "a roll sat still past its window with no reason in the status",
	"X keep-ratio":                  "a side left the keep-ratio walk",
	"Y loss-charged-once":           "one loss was charged to more than one reader",
	// Check lines with no letter, named by what the line says.
	"run-left-open":                   "a rollout run was still open at the end of the case",
	"run-count-off":                   "the run opened or closed a different number of times than the case expects",
	"instance-never-whole-again":      "an Instance the loss took never came back whole (every pod Ready and serving) by the end",
	"other-component-changed-pods":    "a Component the push did not change swapped pods",
	"pushed-member-not-fully-rotated": "a Component the push changed still ran pods of the old version at the end",
	"started-twice":                   "an Instance started twice toward the new revision",
	"scale-up-started-while-held":     "a scale-up built a new Instance on the pushed revision while the push was held",
	"hold-not-reported":               "a hold the operation took is not reported after it",
	"wrong-instances-removed":         "a scale removed other Instances than the ones planned",
	"ratio-band-violated":             "the group's RatioBalanced band stood past its tolerance for the sustain window",
}
