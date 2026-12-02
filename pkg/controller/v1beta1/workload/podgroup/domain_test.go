package podgroup

import "testing"

func TestRunningDomainRecordsOneLabelAndOnePodSet(t *testing.T) {
	for _, value := range []string{"rack-a", ""} {
		domain := RunningDomain{Key: "example.com/rack", Value: value, Members: 4, Build: 17}
		if got := ReadRunningDomain(domain.String()); got != domain {
			t.Fatalf("read %+v, want %+v", got, domain)
		}
	}
	for _, record := range []string{"", "rack=west", "rack=west members=1 build=2", "rack=west members=2 build=0"} {
		if got := ReadRunningDomain(record); got.Key != "" {
			t.Errorf("read %+v from incomplete gang record %q", got, record)
		}
	}
}
