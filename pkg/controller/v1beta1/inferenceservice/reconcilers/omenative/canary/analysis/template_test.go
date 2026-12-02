package analysis

import "testing"

// Query templates substitute the service and revision names.

func TestRenderQuery(t *testing.T) {
	tc := TemplateContext{CanaryService: "svc-rev-abc", Namespace: "ns"}
	out, err := RenderQuery(`rate({service="{{.CanaryService}}"}[1m])`, tc)
	if err != nil {
		t.Fatal(err)
	}
	if want := `rate({service="svc-rev-abc"}[1m])`; out != want {
		t.Errorf("got %q, want %q", out, want)
	}
	if _, err := RenderQuery(`{{.DoesNotExist}}`, tc); err == nil {
		t.Error("expected error for unknown template field")
	}
}
