package coordination

import (
	"context"
	"errors"
	"math/rand"
	"reflect"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

// ownedLeafChange changes one leaf of the owned fields of a Service.
type ownedLeafChange struct {
	path   string
	change func(*corev1.Service)
}

// ownedLeafChanges are the changes to a stored per-revision Service: each
// map emptied, grown, changed in one value and shrunk; each list emptied
// and grown; each scalar and pointer of the owner reference and of a port
// moved, cleared or filled; the flag flipped. A routing Service carries a
// published port, so its list holds the port's leaves; a headless one
// carries none, so its list only grows the ports. selectorDeleteKey is a
// selector entry the side carries.
func ownedLeafChanges(selectorDeleteKey string, withPorts bool) []ownedLeafChange {
	changes := []ownedLeafChange{
		{"labels=nil", func(s *corev1.Service) { s.Labels = nil }},
		{"labels={}", func(s *corev1.Service) { s.Labels = map[string]string{} }},
		{"labels+1", func(s *corev1.Service) { s.Labels["added"] = "" }},
		{"labels[component]", func(s *corev1.Service) { s.Labels[constants.OMEComponentLabel] = "decoder" }},
		{"labels-managed-by", func(s *corev1.Service) { delete(s.Labels, query.LabelManagedBy) }},
		{"ownerReferences=nil", func(s *corev1.Service) { s.OwnerReferences = nil }},
		{"ownerReferences=[]", func(s *corev1.Service) { s.OwnerReferences = []metav1.OwnerReference{} }},
		{"ownerReferences+1", func(s *corev1.Service) { s.OwnerReferences = append(s.OwnerReferences, metav1.OwnerReference{}) }},
		{"ownerReferences[0].apiVersion", func(s *corev1.Service) { s.OwnerReferences[0].APIVersion += "x" }},
		{"ownerReferences[0].kind", func(s *corev1.Service) { s.OwnerReferences[0].Kind += "x" }},
		{"ownerReferences[0].name", func(s *corev1.Service) { s.OwnerReferences[0].Name += "x" }},
		{"ownerReferences[0].uid", func(s *corev1.Service) { s.OwnerReferences[0].UID += "x" }},
		{"ownerReferences[0].controller=nil", func(s *corev1.Service) { s.OwnerReferences[0].Controller = nil }},
		{"ownerReferences[0].controller=false", func(s *corev1.Service) { s.OwnerReferences[0].Controller = ptr.To(false) }},
		{"ownerReferences[0].blockOwnerDeletion=nil", func(s *corev1.Service) { s.OwnerReferences[0].BlockOwnerDeletion = nil }},
		{"ownerReferences[0].blockOwnerDeletion=false", func(s *corev1.Service) { s.OwnerReferences[0].BlockOwnerDeletion = ptr.To(false) }},
		{"selector=nil", func(s *corev1.Service) { s.Spec.Selector = nil }},
		{"selector={}", func(s *corev1.Service) { s.Spec.Selector = map[string]string{} }},
		{"selector+1", func(s *corev1.Service) { s.Spec.Selector["added"] = "" }},
		{"selector[revision]", func(s *corev1.Service) { s.Spec.Selector[query.LabelRevisionHash] = "other" }},
		{"selector-" + selectorDeleteKey, func(s *corev1.Service) { delete(s.Spec.Selector, selectorDeleteKey) }},
		{"publishNotReadyAddresses", func(s *corev1.Service) { s.Spec.PublishNotReadyAddresses = !s.Spec.PublishNotReadyAddresses }},
	}
	if !withPorts {
		changes = append(changes, ownedLeafChange{"ports+1", func(s *corev1.Service) {
			s.Spec.Ports = append(s.Spec.Ports, corev1.ServicePort{})
		}})
		return changes
	}
	return append(changes,
		ownedLeafChange{"ports=nil", func(s *corev1.Service) { s.Spec.Ports = nil }},
		ownedLeafChange{"ports=[]", func(s *corev1.Service) { s.Spec.Ports = []corev1.ServicePort{} }},
		ownedLeafChange{"ports+1", func(s *corev1.Service) { s.Spec.Ports = append(s.Spec.Ports, corev1.ServicePort{}) }},
		ownedLeafChange{"ports[0].name", func(s *corev1.Service) { s.Spec.Ports[0].Name += "x" }},
		ownedLeafChange{"ports[0].protocol", func(s *corev1.Service) { s.Spec.Ports[0].Protocol = corev1.ProtocolUDP }},
		ownedLeafChange{"ports[0].appProtocol=nil", func(s *corev1.Service) { s.Spec.Ports[0].AppProtocol = nil }},
		ownedLeafChange{"ports[0].appProtocol", func(s *corev1.Service) { s.Spec.Ports[0].AppProtocol = ptr.To("http") }},
		ownedLeafChange{"ports[0].appProtocol=empty", func(s *corev1.Service) { s.Spec.Ports[0].AppProtocol = ptr.To("") }},
		ownedLeafChange{"ports[0].port", func(s *corev1.Service) { s.Spec.Ports[0].Port++ }},
		ownedLeafChange{"ports[0].targetPort.type", func(s *corev1.Service) { s.Spec.Ports[0].TargetPort = intstr.FromInt32(8000) }},
		ownedLeafChange{"ports[0].targetPort.strVal", func(s *corev1.Service) { s.Spec.Ports[0].TargetPort = intstr.FromString("web") }},
		ownedLeafChange{"ports[0].targetPort.intVal", func(s *corev1.Service) {
			s.Spec.Ports[0].TargetPort = intstr.FromInt32(8000)
		}},
		ownedLeafChange{"ports[0].nodePort", func(s *corev1.Service) { s.Spec.Ports[0].NodePort++ }},
	)
}

// keptLeafChange leaves the owned fields as rendered: a field the writer
// does not own, or a nil map or list where the render holds none.
type keptLeafChange struct {
	path   string
	change func(*corev1.Service)
}

// keptLeafChanges are the changes a stored Service keeps without a write:
// another owner's annotation, the cluster IP, the type, the apiserver's
// defaults, the status, the identity, and a nil against an empty list of
// ports on a headless Service.
func keptLeafChanges(withEmptyPorts bool) []keptLeafChange {
	changes := []keptLeafChange{
		{"an annotation", func(s *corev1.Service) { s.Annotations = map[string]string{"example.com/note": "kept"} }},
		{"the cluster IP", func(s *corev1.Service) { s.Spec.ClusterIP, s.Spec.ClusterIPs = "10.0.0.9", []string{"10.0.0.9"} }},
		{"the type", func(s *corev1.Service) { s.Spec.Type = corev1.ServiceTypeNodePort }},
		{"the session affinity", func(s *corev1.Service) { s.Spec.SessionAffinity = corev1.ServiceAffinityClientIP }},
		{"the status", func(s *corev1.Service) {
			s.Status.LoadBalancer.Ingress = []corev1.LoadBalancerIngress{{IP: "203.0.113.7"}}
		}},
		{"the resource version", func(s *corev1.Service) { s.ResourceVersion = "8" }},
	}
	if withEmptyPorts {
		changes = append(changes, keptLeafChange{"empty ports", func(s *corev1.Service) { s.Spec.Ports = []corev1.ServicePort{} }})
	}
	return changes
}

// The read answers as the semantic compare of the owned fields answers on
// every leaf of a stored Service: one that differs in an owned leaf reads
// as different, one that differs outside them reads as matching, and a
// Service matches its own copy. The leaves are listed by hand, so the field
// counts of the types they belong to are held: a field added to a port, an
// owner reference, the target port or the owned set fails this test until
// the read covers it and the list changes it.
func TestPerRevisionServiceWrite_MatchesCachedAgreesWithTheSemanticCompareOnEveryOwnedLeaf(t *testing.T) {
	t.Parallel()
	for name, want := range map[string]struct {
		typ    reflect.Type
		fields int
	}{
		"a port":             {reflect.TypeOf(corev1.ServicePort{}), 6},
		"an owner reference": {reflect.TypeOf(metav1.OwnerReference{}), 6},
		"a target port":      {reflect.TypeOf(intstr.IntOrString{}), 3},
		"the owned fields":   {reflect.TypeOf(perRevisionServiceFields{}), 5},
	} {
		if got := want.typ.NumField(); got != want.fields {
			t.Fatalf("%s has %d fields, this test knows %d; read the new field in the compare and change it here", name, got, want.fields)
		}
	}
	w := newServiceWriteWorld(t)
	for _, write := range w.sides() {
		side := sideName(write)
		desired, err := write.desired()
		if err != nil {
			t.Fatalf("%s: render: %v", side, err)
		}
		want := perRevisionServiceFieldsOf(desired)
		selectorDeleteKey := query.LabelRunner
		if write.headless {
			selectorDeleteKey = query.LabelManagedBy
		}
		for _, leaf := range ownedLeafChanges(selectorDeleteKey, !write.headless) {
			changed := desired.DeepCopy()
			leaf.change(changed)
			if equality.Semantic.DeepEqual(want, perRevisionServiceFieldsOf(changed)) {
				t.Errorf("%s/%s: the semantic compare reads the changed Service as equal; the change is not one", side, leaf.path)
			}
			if write.matchesCached(changed) {
				t.Errorf("%s/%s: matchesCached = true, the semantic compare says false", side, leaf.path)
			}
			if !write.matchesCached(desired.DeepCopy()) {
				t.Errorf("%s/%s: the rendered Service and its copy read as different", side, leaf.path)
			}
		}
		for _, kept := range keptLeafChanges(write.headless) {
			changed := desired.DeepCopy()
			kept.change(changed)
			if !equality.Semantic.DeepEqual(want, perRevisionServiceFieldsOf(changed)) {
				t.Errorf("%s/%s: the semantic compare reads the kept change as different; the fixture is wrong", side, kept.path)
			}
			if !write.matchesCached(changed) {
				t.Errorf("%s/%s: matchesCached = false over a field the writer does not own", side, kept.path)
			}
		}
	}
}

// matchDraw is one randomized shape of a revision's pair: the inputs the
// builders read.
type matchDraw struct {
	component    v1beta1.ComponentType
	hash         string
	protocol     string
	routing      RevisionRoutingSelector
	ports        []corev1.ContainerPort
	appProtocols map[string]string
}

// matchDraws is 200 revisions drawn from a fixed seed: both Components,
// hashes, a pairing protocol present or absent, every routing mode, port
// sets with the serving port named, unnamed, first or missing, and app
// protocols declared, empty or absent.
func matchDraws() []matchDraw {
	rng := rand.New(rand.NewSource(20261127))
	components := []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}
	routings := []RevisionRoutingSelector{{}, {LeaderOnly: true}, {LeaderOnly: true, PodOrdinal: true}, {PodOrdinal: true}}
	portSets := [][]corev1.ContainerPort{
		nil,
		{},
		{{Name: "http", ContainerPort: 8000}},
		{{Name: "http", ContainerPort: 8000, Protocol: corev1.ProtocolTCP}},
		{{ContainerPort: 9000, Protocol: corev1.ProtocolUDP}},
		{{Name: "metrics", ContainerPort: 9090}, {Name: "http", ContainerPort: 8000}},
		{{Name: "dist", ContainerPort: 5000}, {ContainerPort: 6000}},
	}
	protocolSets := []map[string]string{
		nil,
		{},
		{"http": "kubernetes.io/h2c"},
		{"http": "kubernetes.io/ws"},
		{"other": "kubernetes.io/h2c"},
	}
	var draws []matchDraw
	for i := 0; i < 200; i++ {
		protocol := ""
		if rng.Intn(2) == 0 {
			protocol = "transfer-v2"
		}
		draws = append(draws, matchDraw{
			component:    components[rng.Intn(len(components))],
			hash:         []string{"hash1", "a02f9c1e"}[rng.Intn(2)],
			protocol:     protocol,
			routing:      routings[rng.Intn(len(routings))],
			ports:        portSets[rng.Intn(len(portSets))],
			appProtocols: protocolSets[rng.Intn(len(protocolSets))],
		})
	}
	return draws
}

// The read agrees with the rendered compare on every randomized draw: over
// the rendered Service itself, over each owned leaf changed alone, and over
// each kept change. A draw the builders refuse is refused by the read's own
// checks first, without rendering.
func TestPerRevisionServiceWrite_MatchesCachedAgreesWithTheRenderedCompareOnRandomDraws(t *testing.T) {
	t.Parallel()
	for n, draw := range matchDraws() {
		checkMatchDraw(t, n, draw)
	}
}

// checkMatchDraw holds one draw's pair to the rendered compare: each side
// matches its render, answers as the semantic compare on every leaf, and
// refuses exactly the draws the render refuses.
func checkMatchDraw(t *testing.T, n int, draw matchDraw) {
	t.Helper()
	isvc := testISVC()
	isvc.Name, isvc.UID = "fleet-draw", "fleet-draw-uid"
	pair, err := resolveForDraw(isvc, draw)
	if err != nil {
		t.Fatalf("draw %d: resolve: %v", n, err)
	}
	for _, write := range []perRevisionServiceWrite{pair.routing, pair.headless} {
		checkMatchDrawSide(t, n, draw, write)
	}
}

// checkMatchDrawSide holds one side of one draw to the rendered compare.
func checkMatchDrawSide(t *testing.T, n int, draw matchDraw, write perRevisionServiceWrite) {
	t.Helper()
	side := sideName(write)
	desired, err := write.desired()
	if err != nil {
		if len(draw.ports) > 0 {
			t.Fatalf("draw %d/%s could not build a Service for declared ports %v (%v)", n, side, draw.ports, err)
		}
		checkMatchRefusal(t, n, side, write, err)
		return
	}
	if !write.headless {
		if _, ok := servingContainerPort(draw.ports); !ok {
			t.Fatalf("draw %d/%s: the render passes where no serving port exists", n, side)
		}
	}
	want := perRevisionServiceFieldsOf(desired)
	if !write.matchesCached(desired.DeepCopy()) {
		t.Errorf("draw %d/%s: the rendered Service reads as different from itself", n, side)
	}
	for _, leaf := range ownedLeafChanges(query.LabelRevisionHash, !write.headless) {
		changed := desired.DeepCopy()
		leaf.change(changed)
		checkMatchAnswer(t, n, side, leaf.path, want, perRevisionServiceFieldsOf(changed), write.matchesCached(changed))
	}
	for _, kept := range keptLeafChanges(write.headless) {
		changed := desired.DeepCopy()
		kept.change(changed)
		checkMatchAnswer(t, n, side, kept.path, want, perRevisionServiceFieldsOf(changed), write.matchesCached(changed))
	}
}

// A routing Service without a port fails validation before the writer reads the cache.
func checkMatchRefusal(t *testing.T, n int, side string, write perRevisionServiceWrite, renderErr error) {
	t.Helper()
	if write.headless || !errors.Is(renderErr, ErrNoServingPort) {
		t.Fatalf("draw %d/%s: unexpected render error %v", n, side, renderErr)
	}
	cache := newPassCache()
	err := ensureService(context.Background(), cache, write)
	want := "build per-revision service " + write.name + ": " + renderErr.Error()
	if !errors.Is(err, ErrNoServingPort) || err.Error() != want {
		t.Fatalf("draw %d/%s: writer returned %v, want %s", n, side, err, want)
	}
	if cache.reads != 0 || cache.writes != 0 {
		t.Errorf("draw %d/%s: missing port caused %d reads and %d writes", n, side, cache.reads, cache.writes)
	}
}

// checkMatchAnswer holds one read to the semantic compare's answer.
func checkMatchAnswer(t *testing.T, n int, side, path string, want, got perRevisionServiceFields, match bool) {
	t.Helper()
	if want, got := equality.Semantic.DeepEqual(want, got), match; want != got {
		t.Errorf("draw %d/%s/%s: matchesCached = %v, the semantic compare says %v", n, side, path, match, want)
	}
}

// resolveForDraw resolves a revision's pair from one draw, with the
// ControllerRevision a pairing protocol needs served from a stand-in.
func resolveForDraw(isvc *v1beta1.InferenceService, draw matchDraw) (perRevisionPair, error) {
	cache := newPassCache()
	cache.put(pairingCR(isvc.Namespace, isvc.Name, draw.component, draw.hash, draw.protocol))
	return resolvePerRevisionPair(context.Background(), cache, isvc, draw.component, draw.hash, draw.routing, draw.ports, draw.appProtocols)
}

func TestPerRevisionServiceWriter_RepairsEachLabelAndSelectorValue(t *testing.T) {
	t.Parallel()
	w := newServiceWriteWorld(t)
	for _, side := range w.sides() {
		for field, values := range map[string]func(*corev1.Service) map[string]string{
			"labels":   func(s *corev1.Service) map[string]string { return s.Labels },
			"selector": func(s *corev1.Service) map[string]string { return s.Spec.Selector },
		} {
			for key := range values(w.rendered(t, side)) {
				t.Run(sideName(side)+"/"+field+"/"+key, func(t *testing.T) {
					w := newServiceWriteWorld(t)
					want := w.stored(t, side.name)
					w.change(t, side.name, func(s *corev1.Service) { values(s)[key] += "-other" })
					if _, writes := w.pass(t, w.cache); writes != 1 {
						t.Fatalf("wrote %d Services after one value changed, want 1", writes)
					}
					if got := w.stored(t, side.name); !equality.Semantic.DeepEqual(want, got) {
						t.Errorf("after the write, %s has %v, want %v", field, values(got), values(want))
					}
				})
			}
		}
	}
}
