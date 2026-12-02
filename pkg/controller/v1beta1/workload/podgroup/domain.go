package podgroup

import (
	"strconv"
	"strings"

	scheduling "sigs.k8s.io/scheduler-plugins/apis/scheduling/v1alpha1"
)

// AnnotationRunningDomain identifies the last complete gang by its node label, size and pod set number.
const AnnotationRunningDomain = "ome.io/running-domain"

type RunningDomain struct {
	Key, Value string
	Members    int32
	Build      int64
}

// The label selector comes first so an operator can use it directly to list the gang's nodes.
func (d RunningDomain) String() string {
	return d.Key + "=" + d.Value + " members=" + strconv.FormatInt(int64(d.Members), 10) + " build=" + strconv.FormatInt(d.Build, 10)
}

func ReadRunningDomain(record string) RunningDomain {
	label, counts, ok := strings.Cut(record, " members=")
	if !ok {
		return RunningDomain{}
	}
	key, value, labeled := strings.Cut(label, "=")
	size, build, counted := strings.Cut(counts, " build=")
	members, sizeErr := strconv.ParseInt(size, 10, 32)
	number, buildErr := strconv.ParseInt(build, 10, 64)
	if !labeled || key == "" || !counted || sizeErr != nil || members < 2 || buildErr != nil || number < 1 {
		return RunningDomain{}
	}
	return RunningDomain{Key: key, Value: value, Members: int32(members), Build: number}
}

func SetRunningDomain(group *scheduling.PodGroup, record string) {
	if record == "" {
		delete(group.Annotations, AnnotationRunningDomain)
		return
	}
	if group.Annotations == nil {
		group.Annotations = make(map[string]string)
	}
	group.Annotations[AnnotationRunningDomain] = record
}
