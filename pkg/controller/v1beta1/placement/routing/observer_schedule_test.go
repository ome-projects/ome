package routing

import (
	"errors"
	"net/url"
	"reflect"
	"testing"

	"k8s.io/apimachinery/pkg/types"
)

// The scheduler validates and sorts observation targets.

var (
	normalizeTestOwner   = types.UID("owner-a")
	normalizeTestMapKey  = types.NamespacedName{Namespace: "team-a", Name: "map-a"}
	normalizeTestRefused = errors.New("policy refuses this target")
)

func normalizeTestTarget(cluster, endpoint string) Target {
	return Target{
		OwnerUID: normalizeTestOwner,
		Map:      normalizeTestMapKey,
		Cluster:  cluster,
		URL:      endpoint,
	}
}

func normalizeAcceptRule(Target) error { return nil }

func normalizeRefuseRule(Target) error { return normalizeTestRefused }

func normalizeMapTarget(cluster, endpoint string, altered types.NamespacedName) Target {
	target := normalizeTestTarget(cluster, endpoint)
	target.Map = altered
	return target
}

type normalizeCase struct {
	name       string
	targets    []Target
	policyRule func(Target) error
	wantError  string
}

func checkNormalizeCases(t *testing.T, cases []normalizeCase) {
	t.Helper()
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			got, err := normalizeTargets("probe", normalizeTestOwner, normalizeTestMapKey, testCase.targets, testCase.policyRule)
			if testCase.wantError == "" {
				if err != nil {
					t.Fatalf("normalizeTargets() error = %v, want no error", err)
				}
				if len(testCase.targets) == 0 && len(got) != 0 {
					t.Fatalf("normalizeTargets() = %v, want no targets", got)
				}
				return
			}
			if err == nil {
				t.Fatalf("normalizeTargets() error = nil, want %q", testCase.wantError)
			}
			if err.Error() != testCase.wantError {
				t.Fatalf("normalizeTargets() error = %q, want %q", err.Error(), testCase.wantError)
			}
			if got != nil {
				t.Fatalf("normalizeTargets() = %v, want nil targets on error", got)
			}
		})
	}
}

var normalizeIdentityCases = []normalizeCase{
	{
		name:       "empty input list returns no targets and no error",
		policyRule: normalizeAcceptRule,
	},
	{
		name: "empty owner UID fails before anything else is read",
		targets: []Target{{
			Map:     normalizeTestMapKey,
			Cluster: "cluster-a",
			URL:     "https://cluster-a.example.com",
		}},
		policyRule: normalizeAcceptRule,
		wantError:  `probe target cluster "cluster-a" has an empty owner UID`,
	},
	{
		name: "another owner fails and names both UIDs",
		targets: []Target{func() Target {
			target := normalizeTestTarget("cluster-a", "https://cluster-a.example.com")
			target.OwnerUID = "owner-b"
			return target
		}()},
		policyRule: normalizeAcceptRule,
		wantError:  `probe target cluster "cluster-a" has owner UID "owner-b", want "owner-a"`,
	},
	{
		name: "empty TrafficMap namespace fails as an empty identity",
		targets: []Target{
			normalizeMapTarget("cluster-a", "https://cluster-a.example.com", types.NamespacedName{Name: "map-a"}),
		},
		policyRule: normalizeAcceptRule,
		wantError:  `probe target cluster "cluster-a" has an empty TrafficMap identity`,
	},
	{
		name: "empty TrafficMap name fails as an empty identity",
		targets: []Target{
			normalizeMapTarget("cluster-a", "https://cluster-a.example.com", types.NamespacedName{Namespace: "team-a"}),
		},
		policyRule: normalizeAcceptRule,
		wantError:  `probe target cluster "cluster-a" has an empty TrafficMap identity`,
	},
	{
		name: "another TrafficMap fails and names both maps",
		targets: []Target{
			normalizeMapTarget("cluster-a", "https://cluster-a.example.com", types.NamespacedName{Namespace: "team-b", Name: "map-b"}),
		},
		policyRule: normalizeAcceptRule,
		wantError:  `probe target cluster "cluster-a" belongs to TrafficMap "team-b/map-b", want "team-a/map-a"`,
	},
	{
		name: "the same map name in another namespace still fails",
		targets: []Target{
			normalizeMapTarget("cluster-a", "https://cluster-a.example.com", types.NamespacedName{Namespace: "team-b", Name: "map-a"}),
		},
		policyRule: normalizeAcceptRule,
		wantError:  `probe target cluster "cluster-a" belongs to TrafficMap "team-b/map-a", want "team-a/map-a"`,
	},
	{
		name: "the same namespace with another map name still fails",
		targets: []Target{
			normalizeMapTarget("cluster-a", "https://cluster-a.example.com", types.NamespacedName{Namespace: "team-a", Name: "map-b"}),
		},
		policyRule: normalizeAcceptRule,
		wantError:  `probe target cluster "cluster-a" belongs to TrafficMap "team-a/map-b", want "team-a/map-a"`,
	},
}

var normalizeRuleCases = []normalizeCase{
	{
		name: "a rule that refuses fails with the rule error unchanged",
		targets: []Target{
			normalizeTestTarget("cluster-a", "https://cluster-a.example.com"),
		},
		policyRule: normalizeRefuseRule,
		wantError:  normalizeTestRefused.Error(),
	},
	{
		name: "a wrong owner fails before the rule runs",
		targets: []Target{func() Target {
			target := normalizeTestTarget("cluster-a", "https://cluster-a.example.com")
			target.OwnerUID = "owner-b"
			return target
		}()},
		policyRule: normalizeRefuseRule,
		wantError:  `probe target cluster "cluster-a" has owner UID "owner-b", want "owner-a"`,
	},
	{
		name: "the rule runs before the empty cluster name check",
		targets: []Target{
			normalizeTestTarget("", "https://cluster-a.example.com"),
		},
		policyRule: normalizeRefuseRule,
		wantError:  normalizeTestRefused.Error(),
	},
	{
		name: "no rule set skips the rule check",
		targets: []Target{
			normalizeTestTarget("cluster-a", "https://cluster-a.example.com"),
		},
	},
}

var normalizeClusterCases = []normalizeCase{
	{
		name: "an empty cluster name fails",
		targets: []Target{
			normalizeTestTarget("", "https://cluster-a.example.com"),
		},
		policyRule: normalizeAcceptRule,
		wantError:  `probe target cluster is empty`,
	},
	{
		name: "two empty cluster names fail as empty, not as duplicated",
		targets: []Target{
			normalizeTestTarget("", "https://one.example.com"),
			normalizeTestTarget("", "https://two.example.com"),
		},
		policyRule: normalizeAcceptRule,
		wantError:  `probe target cluster is empty`,
	},
	{
		name: "a cluster name given twice fails on the second target",
		targets: []Target{
			normalizeTestTarget("cluster-a", "https://one.example.com"),
			normalizeTestTarget("cluster-a", "https://two.example.com"),
		},
		policyRule: normalizeAcceptRule,
		wantError:  `probe target cluster "cluster-a" is duplicated`,
	},
	{
		name: "a bad second target drops the good first one",
		targets: []Target{
			normalizeTestTarget("cluster-a", "https://cluster-a.example.com"),
			normalizeTestTarget("", "https://cluster-b.example.com"),
		},
		policyRule: normalizeAcceptRule,
		wantError:  `probe target cluster is empty`,
	},
}

var normalizeEndpointCases = []normalizeCase{
	{
		name: "an endpoint that cannot be parsed fails and keeps the cause",
		targets: []Target{
			normalizeTestTarget("cluster-a", "://missing-scheme"),
		},
		policyRule: normalizeAcceptRule,
		wantError:  `probe target cluster "cluster-a": parse endpoint URL: parse "://missing-scheme": missing protocol scheme`,
	},
	{
		name: "a relative endpoint fails as not absolute",
		targets: []Target{
			normalizeTestTarget("cluster-a", "/relative/path"),
		},
		policyRule: normalizeAcceptRule,
		wantError:  `probe target cluster "cluster-a": endpoint URL "/relative/path" must be absolute`,
	},
}

func TestNormalizeTargets_EmptyInput_ReturnsAnEmptySlice(t *testing.T) {
	for _, input := range [][]Target{nil, {}} {
		got, err := normalizeTargets("probe", normalizeTestOwner, normalizeTestMapKey, input, nil)
		if err != nil || got == nil || len(got) != 0 {
			t.Fatalf("normalizeTargets(%#v) = (%#v, %v), want an empty slice and no error", input, got, err)
		}
	}
}

func TestNormalizeTargets_Identity_SaysWhichOwnerOrMapFails(t *testing.T) {
	checkNormalizeCases(t, normalizeIdentityCases)
}

func TestNormalizeTargets_Rule_ReturnsTheOriginalError(t *testing.T) {
	target := normalizeTestTarget("cluster-a", "https://a.example.com")
	_, err := normalizeTargets("probe", normalizeTestOwner, normalizeTestMapKey, []Target{target}, normalizeRefuseRule)
	if err != normalizeTestRefused {
		t.Fatalf("normalizeTargets() returned %T (%v), want the error from the policy", err, err)
	}
}

func TestNormalizeTargets_Rule_RunsBetweenIdentityAndClusterName(t *testing.T) {
	checkNormalizeCases(t, normalizeRuleCases)
}

func TestNormalizeTargets_ClusterName_ReportsARepeatBeforeAnInvalidEndpoint(t *testing.T) {
	targets := []Target{
		normalizeTestTarget("cluster-a", "https://a.example.com"),
		normalizeTestTarget("cluster-a", "/relative"),
	}
	got, err := normalizeTargets("probe", normalizeTestOwner, normalizeTestMapKey, targets, nil)
	const want = `probe target cluster "cluster-a" is duplicated`
	if got != nil || err == nil || err.Error() != want {
		t.Fatalf("normalizeTargets() = (%#v, %v), want (nil, %q)", got, err, want)
	}
}

func TestNormalizeTargets_ClusterName_SaysWhichNameFails(t *testing.T) {
	checkNormalizeCases(t, normalizeClusterCases)
}

func TestNormalizeTargets_Endpoint_SaysWhichURLFails(t *testing.T) {
	checkNormalizeCases(t, normalizeEndpointCases)
}

func TestNormalizeTargets_Endpoint_ReturnsTheParseError(t *testing.T) {
	target := normalizeTestTarget("cluster-a", "https://a.example.com/%zz")
	_, err := normalizeTargets("probe", normalizeTestOwner, normalizeTestMapKey, []Target{target}, nil)
	var parseError *url.Error
	if !errors.As(err, &parseError) || parseError.URL != target.URL {
		t.Fatalf("normalizeTargets() error = %v, want a parse error for %q", err, target.URL)
	}
}

func TestNormalizeTargets_ValidTargets_ReturnsCanonicalEndpointsSortedByCluster(t *testing.T) {
	input := []Target{
		normalizeTestTarget("cluster-b", "HTTPS://CLUSTER-B.EXAMPLE.COM/some/path#fragment"),
		normalizeTestTarget("cluster-a", "https://cluster-a.example.com"),
	}
	before := append([]Target(nil), input...)
	got, err := normalizeTargets("probe", normalizeTestOwner, normalizeTestMapKey, input, normalizeAcceptRule)
	if err != nil {
		t.Fatalf("normalizeTargets() error = %v, want no error", err)
	}
	want := []Target{
		{
			OwnerUID: normalizeTestOwner,
			Map:      normalizeTestMapKey,
			Cluster:  "cluster-a",
			URL:      "https://cluster-a.example.com",
		},
		{
			OwnerUID: normalizeTestOwner,
			Map:      normalizeTestMapKey,
			Cluster:  "cluster-b",
			URL:      "https://cluster-b.example.com/some/path",
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("normalizeTargets() = %#v, want %#v", got, want)
	}
	if !reflect.DeepEqual(input, before) {
		t.Fatalf("normalizeTargets() changed its input to %#v, want %#v", input, before)
	}
}

func TestNormalizeTargets_Rule_SeesTheUnchangedInput(t *testing.T) {
	input := normalizeTestTarget("cluster-b", "HTTPS://CLUSTER-B.EXAMPLE.COM")
	var seen []Target
	_, err := normalizeTargets("probe", normalizeTestOwner, normalizeTestMapKey, []Target{input}, func(target Target) error {
		seen = append(seen, target)
		return nil
	})
	if err != nil {
		t.Fatalf("normalizeTargets() error = %v, want no error", err)
	}
	if !reflect.DeepEqual(seen, []Target{input}) {
		t.Fatalf("rule saw %#v, want the untouched input %#v", seen, []Target{input})
	}
}

func TestNormalizeTargets_VisitsTargetsInOrderUntilTheRuleRefuses(t *testing.T) {
	input := []Target{
		normalizeTestTarget("cluster-c", "https://c.example.com"),
		normalizeTestTarget("cluster-a", "https://a.example.com"),
		normalizeTestTarget("cluster-b", "https://b.example.com"),
	}
	var visited []Target
	rule := func(target Target) error {
		visited = append(visited, target)
		if target.Cluster == "cluster-a" {
			return normalizeTestRefused
		}
		return nil
	}
	got, err := normalizeTargets("probe", normalizeTestOwner, normalizeTestMapKey, input, rule)
	if err != normalizeTestRefused || got != nil {
		t.Fatalf("normalizeTargets() = (%#v, %v), want (nil, %v)", got, err, normalizeTestRefused)
	}
	if !reflect.DeepEqual(visited, input[:2]) {
		t.Fatalf("rule saw %#v, want %#v", visited, input[:2])
	}
}
