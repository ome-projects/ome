package snapshot

import (
	"testing"

	"k8s.io/apimachinery/pkg/types"
)

func TestBeneficiaryRoundTrip(t *testing.T) {
	b := Beneficiary{Workload: types.NamespacedName{Namespace: "prod", Name: "gang"}, Component: "engine", Instance: 3, Domain: "rack-7"}
	if s := b.String(); s != "prod/gang/engine/3@rack-7" {
		t.Fatalf("String() = %q", s)
	}
	if got, ok := ParseBeneficiary(b.String()); !ok || got != b {
		t.Fatalf("ParseBeneficiary(%q) = %+v, %t", b.String(), got, ok)
	}
}

func TestParseBeneficiaryRefusesOtherForms(t *testing.T) {
	for _, s := range []string{"", "prod/gang", "prod/gang/engine/3", "prod/gang/engine/3@", "prod/gang/engine/x@rack-7",
		"prod/gang/engine/-1@rack-7", "prod//engine/3@rack-7", "prod/gang/engine/3/4@rack-7", "prod/gang/engine/4294967296@rack-7"} {
		if b, ok := ParseBeneficiary(s); ok {
			t.Errorf("ParseBeneficiary(%q) = %+v, want refused", s, b)
		}
	}
}

func TestTargetHoldoffKey(t *testing.T) {
	if got := TargetHoldoffKey("example.com/rack", "r7"); got != "example.com/rack=r7" {
		t.Fatalf("TargetHoldoffKey = %q", got)
	}
}
