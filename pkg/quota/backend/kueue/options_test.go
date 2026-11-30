package kueue

import (
	"strconv"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/validation"
)

// Options is deploy config, so every case here is a misconfiguration an operator
// can actually reach through the chart. Validate runs at startup precisely so
// these fail a launch rather than becoming a queue that admits nothing and
// reports the reason in no object.

func cover() map[corev1.ResourceName]resource.Quantity {
	return map[corev1.ResourceName]resource.Quantity{
		corev1.ResourceCPU:    resource.MustParse("1k"),
		corev1.ResourceMemory: resource.MustParse("1Ti"),
	}
}

const (
	requiredManagerMessage   = "field manager is required when materialization is configured"
	requiredCoverMessage     = "at least one cover resource is required when a field manager is set"
	requiredNamespaceMessage = "at least one enrolled namespace is required when a field manager is set"
)

// Materializing needs all three: a manager to own the fields, a cover so Kueue
// can assign a pod that asks for cpu, and somewhere to put the queues. Any one
// missing is off, not partly on.
func TestOptionsEnabled(t *testing.T) {
	tests := []struct {
		name string
		opts Options
		want bool
	}{
		{"fully configured", Options{
			FieldManager: "ome-quota", CoverResources: cover(),
			EnrolledNamespaces: []string{"ns-a"},
		}, true},
		{"nothing set", Options{}, false},
		{"no field manager", Options{
			CoverResources: cover(), EnrolledNamespaces: []string{"ns-a"},
		}, false},
		{"no cover", Options{
			FieldManager: "ome-quota", EnrolledNamespaces: []string{"ns-a"},
		}, false},
		{
			// A ClusterQueue selecting no namespace admits nothing and holds its
			// LocalQueues nowhere. Writing that is worse than writing nothing.
			name: "no enrolled namespace",
			opts: Options{FieldManager: "ome-quota", CoverResources: cover()},
			want: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.opts.Enabled(); got != tc.want {
				t.Errorf("Enabled() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestOptionsValidate(t *testing.T) {
	invalidNamespace := func(name string) string {
		return "enrolled namespace " + strconv.Quote(name) + " is not a valid namespace name: " +
			strings.Join(validation.IsDNS1123Label(name), "; ")
	}
	tests := []struct {
		name    string
		opts    Options
		wantErr string // "" means the configuration is acceptable
	}{
		{
			// Nothing set is how an operator says materialization is off, which
			// has to be distinguishable from getting it wrong.
			name: "wholly unset is not an error",
			opts: Options{},
		},
		{
			name: "empty settings disable queue creation",
			opts: Options{
				CoverResources:     map[corev1.ResourceName]resource.Quantity{},
				EnrolledNamespaces: []string{},
				AdmissionChecks:    []AdmissionCheckRule{},
			},
		},
		{
			name: "an empty resource name takes precedence over its zero quantity",
			opts: Options{
				FieldManager:       "ome-quota",
				CoverResources:     map[corev1.ResourceName]resource.Quantity{"": resource.MustParse("0")},
				EnrolledNamespaces: []string{"team-a"},
			},
			wantErr: "cover resource name must not be empty",
		},
		{
			name: "a namespace must be a single label",
			opts: Options{
				FieldManager: "ome-quota", CoverResources: cover(),
				EnrolledNamespaces: []string{"team.a"},
			},
			wantErr: `enrolled namespace "team.a" is not a valid namespace name: must not contain dots`,
		},
		{
			name: "fully configured",
			opts: Options{
				FieldManager: "ome-quota", CoverResources: cover(),
				EnrolledNamespaces: []string{"ns-a", "ns-b"},
			},
		},
		{
			name:    "cover without a field manager",
			opts:    Options{CoverResources: cover(), EnrolledNamespaces: []string{"ns-a"}},
			wantErr: requiredManagerMessage,
		},
		{
			name:    "only a cover without a field manager",
			opts:    Options{CoverResources: cover()},
			wantErr: requiredManagerMessage,
		},
		{
			name:    "only a namespace without a field manager",
			opts:    Options{EnrolledNamespaces: []string{"ns-a"}},
			wantErr: requiredManagerMessage,
		},
		{
			name: "a bad cover without a field manager reports the field manager",
			opts: Options{
				CoverResources: map[corev1.ResourceName]resource.Quantity{corev1.ResourceCPU: resource.MustParse("0")},
			},
			wantErr: requiredManagerMessage,
		},
		{
			name:    "field manager without a cover",
			opts:    Options{FieldManager: "ome-quota", EnrolledNamespaces: []string{"ns-a"}},
			wantErr: requiredCoverMessage,
		},
		{
			name:    "field manager alone reports the missing cover first",
			opts:    Options{FieldManager: "ome-quota"},
			wantErr: requiredCoverMessage,
		},
		{
			// Half-configured is the dangerous one: it reads as materialization
			// being on while every rendered queue would select nothing.
			name:    "field manager and cover without an enrolled namespace",
			opts:    Options{FieldManager: "ome-quota", CoverResources: cover()},
			wantErr: requiredNamespaceMessage,
		},
		{
			name: "a cover quantity of zero is not a ceiling",
			opts: Options{
				FieldManager:       "ome-quota",
				CoverResources:     map[corev1.ResourceName]resource.Quantity{corev1.ResourceCPU: resource.MustParse("0")},
				EnrolledNamespaces: []string{"ns-a"},
			},
			wantErr: `cover resource "cpu" must be positive, got 0`,
		},
		{
			// A flag pair "=1k" parses to an empty name, so the check names it.
			name: "a cover with an empty name",
			opts: Options{
				FieldManager:       "ome-quota",
				CoverResources:     map[corev1.ResourceName]resource.Quantity{"": resource.MustParse("1k")},
				EnrolledNamespaces: []string{"ns-a"},
			},
			wantErr: "cover resource name must not be empty",
		},
		{
			name: "a negative cover quantity",
			opts: Options{
				FieldManager:       "ome-quota",
				CoverResources:     map[corev1.ResourceName]resource.Quantity{corev1.ResourceMemory: resource.MustParse("-1")},
				EnrolledNamespaces: []string{"ns-a"},
			},
			wantErr: `cover resource "memory" must be positive, got -1`,
		},
		{
			name: "a bad cover with a bad namespace reports the cover",
			opts: Options{
				FieldManager:       "ome-quota",
				CoverResources:     map[corev1.ResourceName]resource.Quantity{corev1.ResourceCPU: resource.MustParse("0")},
				EnrolledNamespaces: []string{"Not A Namespace"},
			},
			wantErr: `cover resource "cpu" must be positive, got 0`,
		},
		{
			name: "a bad namespace with bad checks reports the namespace",
			opts: Options{
				FieldManager:       "ome-quota",
				CoverResources:     cover(),
				EnrolledNamespaces: []string{"Not A Namespace"},
				AdmissionChecks:    []AdmissionCheckRule{{Name: "Bad_Check"}},
			},
			wantErr: invalidNamespace("Not A Namespace"),
		},
		{
			// A namespace name is a DNS-1123 label. Rendering a LocalQueue into
			// one the apiserver will not accept fails every reconcile with a
			// message nobody reads.
			name: "an unusable namespace name",
			opts: Options{
				FieldManager: "ome-quota", CoverResources: cover(),
				EnrolledNamespaces: []string{"Not A Namespace"},
			},
			wantErr: invalidNamespace("Not A Namespace"),
		},
		{
			name: "an empty namespace name",
			opts: Options{
				FieldManager: "ome-quota", CoverResources: cover(),
				EnrolledNamespaces: []string{""},
			},
			wantErr: invalidNamespace(""),
		},
		{
			// The chart deduplicates, so a duplicate reaching the binary means
			// something bypassed it. Rendering the same LocalQueue twice per
			// leaf is not harmful, but silently accepting it hides the bypass.
			name: "a namespace listed twice",
			opts: Options{
				FieldManager: "ome-quota", CoverResources: cover(),
				EnrolledNamespaces: []string{"ns-a", "ns-a"},
			},
			wantErr: `enrolled namespace "ns-a" is listed more than once`,
		},
		{
			name: "a bad name before a repeat reports the bad name",
			opts: Options{
				FieldManager: "ome-quota", CoverResources: cover(),
				EnrolledNamespaces: []string{"ns-a", "Not A Namespace", "ns-a"},
			},
			wantErr: invalidNamespace("Not A Namespace"),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			checkValidationResult(t, tc.opts, tc.wantErr)
		})
	}
}

// Each admission check a ClusterQueue lists becomes one entry of every
// Workload's check list, which Kueue caps at 8, and Kueue keys both lists by
// name. A configuration Kueue would refuse fails the launch instead of every
// ClusterQueue write.
func TestOptionsValidateAdmissionChecks(t *testing.T) {
	subdomainDetails := func(name string) string {
		return strings.Join(validation.IsDNS1123Subdomain(name), "; ")
	}
	configured := func(rules ...AdmissionCheckRule) Options {
		return Options{
			FieldManager: "ome-quota", CoverResources: cover(),
			EnrolledNamespaces: []string{"ns-a"}, AdmissionChecks: rules,
		}
	}
	nine := make([]AdmissionCheckRule, 9)
	for i := range nine {
		nine[i] = AdmissionCheckRule{Name: "check-" + string(rune('a'+i))}
	}
	tests := []struct {
		name    string
		opts    Options
		wantErr string
	}{
		{
			name: "two checks can share a flavor and use dotted names",
			opts: configured(
				AdmissionCheckRule{Name: "check.a", OnFlavors: []string{"device.small", "device.large"}},
				AdmissionCheckRule{Name: "check.b", OnFlavors: []string{"device.small"}},
			),
		},
		{
			name: "each check validates its own flavors",
			opts: configured(
				AdmissionCheckRule{Name: "first", OnFlavors: []string{"large"}},
				AdmissionCheckRule{Name: "second", OnFlavors: []string{"small", "small"}},
			),
			wantErr: `admission check "second": flavor "small" is listed more than once`,
		},
		{
			name: "a flavor error in the first check is reported before a bad second check",
			opts: configured(
				AdmissionCheckRule{Name: "first", OnFlavors: []string{"small", "small"}},
				AdmissionCheckRule{Name: "Bad_Check"},
			),
			wantErr: `admission check "first": flavor "small" is listed more than once`,
		},
		{name: "one rule on every flavor", opts: configured(AdmissionCheckRule{Name: "slice-check"})},
		{name: "one rule on one flavor", opts: configured(AdmissionCheckRule{Name: "slice-check", OnFlavors: []string{"tpu-a"}})},
		{name: "a name Kubernetes refuses", opts: configured(AdmissionCheckRule{Name: "Slice_Check"}), wantErr: `admission check "Slice_Check" is not a valid object name: ` + subdomainDetails("Slice_Check")},
		{name: "an empty name", opts: configured(AdmissionCheckRule{}), wantErr: `admission check "" is not a valid object name: ` + subdomainDetails("")},
		{name: "the same check twice", opts: configured(AdmissionCheckRule{Name: "slice-check"}, AdmissionCheckRule{Name: "slice-check"}), wantErr: `admission check "slice-check" is listed more than once`},
		{name: "more checks than a Workload holds", opts: configured(nine...), wantErr: "9 admission checks are listed; a Kueue Workload holds at most 8"},
		{
			name: "eight checks fit",
			opts: configured(nine[:8]...),
		},
		{name: "a flavor Kubernetes refuses", opts: configured(AdmissionCheckRule{Name: "slice-check", OnFlavors: []string{"TPU_A"}}), wantErr: `admission check "slice-check": flavor "TPU_A" is not a valid ResourceFlavor name: ` + subdomainDetails("TPU_A")},
		{name: "the same flavor twice", opts: configured(AdmissionCheckRule{Name: "slice-check", OnFlavors: []string{"tpu-a", "tpu-a"}}), wantErr: `admission check "slice-check": flavor "tpu-a" is listed more than once`},
		{
			name:    "nine checks with a bad name report the count",
			opts:    configured(append(append([]AdmissionCheckRule{}, nine[:8]...), AdmissionCheckRule{Name: "Bad_Check"})...),
			wantErr: "9 admission checks are listed; a Kueue Workload holds at most 8",
		},
		{
			name:    "a bad name with a bad flavor reports the name",
			opts:    configured(AdmissionCheckRule{Name: "Bad_Check", OnFlavors: []string{"TPU_A"}}),
			wantErr: `admission check "Bad_Check" is not a valid object name: ` + subdomainDetails("Bad_Check"),
		},
		{
			name: "a repeated name with a bad flavor reports the repeat",
			opts: configured(
				AdmissionCheckRule{Name: "slice-check"},
				AdmissionCheckRule{Name: "slice-check", OnFlavors: []string{"TPU_A"}},
			),
			wantErr: `admission check "slice-check" is listed more than once`,
		},
		{
			name:    "a bad flavor before a repeat reports the bad flavor",
			opts:    configured(AdmissionCheckRule{Name: "slice-check", OnFlavors: []string{"tpu-a", "TPU_A", "tpu-a"}}),
			wantErr: `admission check "slice-check": flavor "TPU_A" is not a valid ResourceFlavor name: ` + subdomainDetails("TPU_A"),
		},
		{
			// A rule with nothing to put it on reads as a check being enforced
			// while no ClusterQueue is written.
			name:    "rules without materialization",
			opts:    Options{AdmissionChecks: []AdmissionCheckRule{{Name: "slice-check"}}},
			wantErr: requiredManagerMessage,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			checkValidationResult(t, tc.opts, tc.wantErr)
		})
	}
}

func checkValidationResult(t *testing.T, options Options, expectedMessage string) {
	t.Helper()
	validationError := options.Validate()
	if validationError == nil {
		if expectedMessage != "" {
			t.Fatalf("Validate() returned nil, want %q", expectedMessage)
		}
		return
	}
	if expectedMessage == "" || validationError.Error() != expectedMessage {
		t.Fatalf("Validate() returned %q, want %q", validationError, expectedMessage)
	}
}
