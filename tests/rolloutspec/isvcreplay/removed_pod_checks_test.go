package isvcreplay_test

import (
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

// removalServing reports a pod that serves: live, past no terminal phase,
// Ready and carrying the serving gate. A pod being deleted or past its end
// can still carry the conditions from before it stopped.
func removalServing(pod *corev1.Pod) bool {
	return pod.DeletionTimestamp == nil && pod.Status.Phase != corev1.PodFailed &&
		pod.Status.Phase != corev1.PodSucceeded && servingPod(pod)
}

// A successful deletion marks the UID as terminating before the next sample.
// A replacement may use the same name while the original UID stays gone.
func removalLeaves(views []replay.TickView, uid k8stypes.UID, removed int) error {
	for _, view := range views[removed-1:] {
		for _, pods := range view.Pods {
			for _, pod := range pods {
				if pod.UID != uid {
					continue
				}
				if pod.DeletionTimestamp == nil {
					return fmt.Errorf("tick %d: the deleted pod %s is still live", view.Tick, pod.Name)
				}
				if view.Tick == views[len(views)-1].Tick {
					return fmt.Errorf("the removed pod is still listed on the last tick")
				}
			}
		}
	}
	return nil
}

// Each revision identifies the runner image that its pods used at deletion.
func removalImages(view replay.TickView) map[string][]string {
	images := map[string][]string{}
	for _, pods := range view.Pods {
		for _, pod := range pods {
			hash, image := pod.Labels[query.LabelRevisionHash], runnerImage(pod)
			if hash != "" && image != "" && !slices.Contains(images[hash], image) {
				images[hash] = append(images[hash], image)
			}
		}
	}
	return images
}

func removalMember(pod *corev1.Pod, index int32, uid k8stypes.UID) bool {
	got, ok := query.InstanceIdxFromLabels(pod)
	return ok && got == index && pod.UID != "" && pod.UID != uid && pod.DeletionTimestamp == nil
}

// A surviving surge pod can answer the loss immediately. Check its image and each new UID
// on this Instance while they still show the runner image OME first gave them.
func firstRemovalAnswer(views []replay.TickView, side v1beta1.ComponentType, index int32, uid k8stypes.UID, removed int) error {
	images := removalImages(views[removed-2])
	seen := map[k8stypes.UID]bool{}
	for _, view := range views[removed-1:] {
		for _, pod := range view.Pods[side] {
			if !removalMember(pod, index, uid) || seen[pod.UID] {
				continue
			}
			hash, image := pod.Labels[query.LabelRevisionHash], runnerImage(pod)
			if hash == "" || image == "" {
				return fmt.Errorf("tick %d: replacement %s needs a revision and a runner image", view.Tick, pod.Name)
			}
			if want := images[hash]; len(want) > 0 && !slices.Contains(want, image) {
				return fmt.Errorf("tick %d: replacement %s runs %s, revision %s ran %v", view.Tick, pod.Name, image, hash, want)
			}
			seen[pod.UID] = true
		}
	}
	if len(seen) == 0 {
		return fmt.Errorf("no pod came back for the %s Instance %d the fault emptied", sideName(side), index)
	}
	return nil
}

// A replacement may itself roll before the last tick. Its Instance must end serving.
func removalRebuilt(views []replay.TickView, side v1beta1.ComponentType, index int32, uid k8stypes.UID, removed int) error {
	if err := firstRemovalAnswer(views, side, index, uid, removed); err != nil {
		return err
	}
	for _, pod := range views[len(views)-1].Pods[side] {
		if removalMember(pod, index, uid) && removalServing(pod) {
			return nil
		}
	}
	return fmt.Errorf("the %s Instance %d the fault emptied holds no serving pod on the last tick", sideName(side), index)
}

// Count two live pods at one index against the ceiling. That index serves only once.
func removalCapacity(pods []*corev1.Pod) (live int32, serving map[int32]bool) {
	serving = map[int32]bool{}
	for _, pod := range pods {
		if pod.DeletionTimestamp != nil {
			continue
		}
		live++
		if index, ok := query.InstanceIdxFromLabels(pod); ok && removalServing(pod) {
			serving[index] = true
		}
	}
	return live, serving
}

func removalBudget(views []replay.TickView, bounds map[v1beta1.ComponentType]memberBudget, side v1beta1.ComponentType, index int32, push, removed int) error {
	for _, view := range views {
		for _, c := range v1beta1.RoleTypes() {
			want, found := bounds[c]
			if !found {
				continue
			}
			live, serving := removalCapacity(view.Pods[c])
			minimum := want.minimum
			if c == side && view.Tick >= removed && !serving[index] {
				minimum--
			}
			if view.Tick >= push && int32(len(serving)) < minimum {
				return fmt.Errorf("tick %d: %d %s Instances serve, and the budget keeps %d", view.Tick, len(serving), sideName(c), minimum)
			}
			if live > want.ceiling {
				return fmt.Errorf("tick %d: %d %s pods run, and the budget allows %d", view.Tick, live, sideName(c), want.ceiling)
			}
		}
	}
	return nil
}

// runnerImage is the image a pod's runner runs.
func runnerImage(pod *corev1.Pod) string {
	for _, container := range pod.Spec.Containers {
		if container.Name == constants.MainContainerName {
			return container.Image
		}
	}
	return ""
}

// sideName names a side in plain words: prefill, decode, or the
// Component's own name.
func sideName(c v1beta1.ComponentType) string {
	if word, ok := sideWords[c]; ok {
		return word
	}
	return string(c)
}
