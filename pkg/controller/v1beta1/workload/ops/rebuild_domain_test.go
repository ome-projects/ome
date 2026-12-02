package ops

import (
	"reflect"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func requiredTerms(terms ...corev1.NodeSelectorTerm) *corev1.Affinity {
	return &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: terms},
	}}
}

func TestRebuiltGangKeepsItsOtherNodeRequirements(t *testing.T) {
	r := runningGangOfTwo(t)
	r.removeOldGang(t)
	exists := corev1.NodeSelectorRequirement{Key: "disk", Operator: corev1.NodeSelectorOpExists}
	fields := corev1.NodeSelectorRequirement{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{"node-a"}}
	r.input.DesiredSpec.PodSpec.Affinity = requiredTerms(corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{exists}},
		corev1.NodeSelectorTerm{}, corev1.NodeSelectorTerm{MatchFields: []corev1.NodeSelectorRequirement{fields}})
	for _, pod := range r.replacements(t) {
		terms := requiredNodeSelector(pod.Spec.Affinity).NodeSelectorTerms
		rule := corev1.NodeSelectorRequirement{Key: r.plan.TopologyKey, Operator: corev1.NodeSelectorOpIn, Values: []string{"west"}}
		want := []corev1.NodeSelectorTerm{
			{MatchExpressions: []corev1.NodeSelectorRequirement{exists, rule}}, {},
			{MatchFields: []corev1.NodeSelectorRequirement{fields}, MatchExpressions: []corev1.NodeSelectorRequirement{rule}},
		}
		if !reflect.DeepEqual(terms, want) {
			t.Errorf("%s requirements = %+v, want %+v", pod.Name, terms, want)
		}
	}
}

func TestGangRebuildLeavesTheDomainOpen(t *testing.T) {
	cases := map[string]func(*testing.T, *domainRebuild){
		"no configured wait": func(_ *testing.T, r *domainRebuild) { r.input.GangDomainFullGrace = 0 },
		"one pod":            func(_ *testing.T, r *domainRebuild) { r.inst.Runners = r.inst.Runners[:1] },
		"no topology key": func(_ *testing.T, r *domainRebuild) {
			r.plan.TopologyKey, r.plan.InstanceTopologyKeys = "", nil
		},
		"new topology key": func(_ *testing.T, r *domainRebuild) {
			r.plan.TopologyKey, r.plan.InstanceTopologyKeys = "example.com/zone", nil
		},
		"different worker count": func(_ *testing.T, r *domainRebuild) { r.inst.Runners[1].Size++ },
		"another attempt":        func(_ *testing.T, r *domainRebuild) { r.recreationCount++ },
		"move": func(_ *testing.T, r *domainRebuild) {
			r.inst.ExcludedNodes = []workload.NodeExclusion{{Node: "node-a", EveryRevision: true}}
		},
		"move in progress": func(_ *testing.T, r *domainRebuild) {
			r.inst.MigrationOverlay = &workload.MigrationOverlay{FromNode: "node-a"}
		},
		"relocation": func(_ *testing.T, r *domainRebuild) {
			r.inst.ExcludedNodes = []workload.NodeExclusion{{Node: "node-a", Revision: r.target.Name}}
		},
		"leader selects its previous domain": func(_ *testing.T, r *domainRebuild) {
			r.input.DesiredSpec.PodSpec.NodeSelector = map[string]string{r.plan.TopologyKey: "west"}
		},
		"worker selects its previous domain": func(_ *testing.T, r *domainRebuild) {
			r.input.DesiredSpec.WorkerPodSpec = &corev1.PodSpec{NodeSelector: map[string]string{r.plan.TopologyKey: "west"}}
		},
		"worker node selector changed": func(_ *testing.T, r *domainRebuild) {
			r.input.DesiredSpec.WorkerPodSpec = &corev1.PodSpec{NodeSelector: map[string]string{"disk": "fast"}}
		},
		"leader node affinity changed": func(_ *testing.T, r *domainRebuild) {
			r.input.DesiredSpec.PodSpec.Affinity = requiredTerms(corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{
				{Key: "disk", Operator: corev1.NodeSelectorOpExists},
			}})
		},
		"domain lost its labels": func(t *testing.T, r *domainRebuild) {
			for _, n := range r.nodes[:2] {
				delete(n.Labels, r.plan.TopologyKey)
				if err := r.deps.Client.Update(t.Context(), n); err != nil {
					t.Fatal(err)
				}
			}
		},
		"worker cannot tolerate the domain": func(t *testing.T, r *domainRebuild) {
			r.input.DesiredSpec.PodSpec.Tolerations = []corev1.Toleration{{Key: "reserved", Operator: corev1.TolerationOpExists}}
			r.input.DesiredSpec.WorkerPodSpec = &corev1.PodSpec{}
			for _, n := range r.nodes[:2] {
				n.Spec.Taints = []corev1.Taint{{Key: "reserved", Effect: corev1.TaintEffectNoSchedule}}
				if err := r.deps.Client.Update(t.Context(), n); err != nil {
					t.Fatal(err)
				}
			}
		},
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			r := runningGangOfTwo(t)
			r.removeOldGang(t)
			change(t, r)
			for _, pod := range r.replacements(t) {
				requireNoRecordedDomain(t, &pod, r.plan.TopologyKey)
			}
		})
	}
}

func requireNoRecordedDomain(t *testing.T, pod *corev1.Pod, key string) {
	t.Helper()
	if _, present := pod.Annotations[query.AnnotationRebuildDomainGrace]; present {
		t.Errorf("%s still carries the domain wait", pod.Name)
	}
	if required := requiredNodeSelector(pod.Spec.Affinity); required != nil {
		for _, term := range required.NodeSelectorTerms {
			for _, rule := range term.MatchExpressions {
				if rule.Key == key && rule.Operator == corev1.NodeSelectorOpIn {
					t.Errorf("%s still requires domain %s", pod.Name, rule.Values)
				}
			}
		}
	}
}

func TestWorkerAuthoredDomainWinsForTheGang(t *testing.T) {
	r := runningGangOfTwo(t)
	r.removeOldGang(t)
	authored := requiredTerms(corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{
		{Key: r.plan.TopologyKey, Operator: corev1.NodeSelectorOpIn, Values: []string{"east"}},
	}})
	r.input.DesiredSpec.WorkerPodSpec = &corev1.PodSpec{Affinity: authored}
	for _, pod := range r.replacements(t) {
		if pod.Labels[query.LabelRunner] == workload.RunnerWorker {
			if !reflect.DeepEqual(requiredNodeSelector(authored), requiredNodeSelector(pod.Spec.Affinity)) {
				t.Errorf("worker requirements = %+v, want the authored domain", pod.Spec.Affinity)
			}
			continue
		}
		requireNoRecordedDomain(t, &pod, r.plan.TopologyKey)
	}
}
