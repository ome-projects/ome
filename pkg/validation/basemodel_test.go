package validation

import (
	"errors"
	"testing"

	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

func TestInvalidClaimAddressKeepsParserError(t *testing.T) {
	const address = "pvc://weights"
	const cause = "invalid PVC storage URI format: missing subpath"
	const message = "invalid PVC storage URI \"pvc://weights\": " + cause
	model := &v1beta1.BaseModelSpec{Storage: &v1beta1.StorageSpec{StorageUri: ptr.To(address)}}
	validationError := ValidatePVCStorage(model, false)
	if validationError == nil || validationError.Error() != message {
		t.Fatalf("got %v, want %q", validationError, message)
	}
	if parserError := errors.Unwrap(validationError); parserError == nil || parserError.Error() != cause {
		t.Errorf("got parser error %v, want %q", parserError, cause)
	}
}

func TestValidatePVCStorage_UriScopeAndDistribution_RejectsWrongPrefixOrSharded(t *testing.T) {
	tests := []struct {
		name            string
		spec            *v1beta1.BaseModelSpec
		isClusterScoped bool
		wantErr         bool
	}{
		{name: "nil spec is allowed", spec: nil},
		{name: "no storage is allowed", spec: &v1beta1.BaseModelSpec{}},
		{
			name: "non-pvc URI is allowed",
			spec: &v1beta1.BaseModelSpec{Storage: &v1beta1.StorageSpec{StorageUri: ptr.To("oci://n/ns/b/bucket/o/path")}},
		},
		{
			name: "valid namespaced PVC URI",
			spec: &v1beta1.BaseModelSpec{Storage: &v1beta1.StorageSpec{StorageUri: ptr.To("pvc://my-pvc/models/llama")}},
		},
		{
			name:            "valid cluster-scoped PVC URI",
			spec:            &v1beta1.BaseModelSpec{Storage: &v1beta1.StorageSpec{StorageUri: ptr.To("pvc://shared:my-pvc/models/llama")}},
			isClusterScoped: true,
		},
		{
			name:    "namespaced BaseModel must not include namespace prefix",
			spec:    &v1beta1.BaseModelSpec{Storage: &v1beta1.StorageSpec{StorageUri: ptr.To("pvc://shared:my-pvc/models/llama")}},
			wantErr: true,
		},
		{
			name:            "ClusterBaseModel must include namespace prefix",
			spec:            &v1beta1.BaseModelSpec{Storage: &v1beta1.StorageSpec{StorageUri: ptr.To("pvc://my-pvc/models/llama")}},
			isClusterScoped: true,
			wantErr:         true,
		},
		{
			name:    "malformed PVC URI",
			spec:    &v1beta1.BaseModelSpec{Storage: &v1beta1.StorageSpec{StorageUri: ptr.To("pvc://")}},
			wantErr: true,
		},
		{
			name: "PVC + Sharded distribution is rejected",
			spec: &v1beta1.BaseModelSpec{
				Storage:      &v1beta1.StorageSpec{StorageUri: ptr.To("pvc://my-pvc/models/llama")},
				Distribution: ptr.To(v1beta1.DistributionSharded),
			},
			wantErr: true,
		},
		{
			name: "PVC + PerNode distribution is allowed",
			spec: &v1beta1.BaseModelSpec{
				Storage:      &v1beta1.StorageSpec{StorageUri: ptr.To("pvc://my-pvc/models/llama")},
				Distribution: ptr.To(v1beta1.DistributionPerNode),
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidatePVCStorage(tc.spec, tc.isClusterScoped)
			if tc.wantErr && err == nil {
				t.Fatalf("expected error, got nil")
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

// An empty expected message means the model passes validation.
type modelStorageCase struct {
	name            string
	model           *v1beta1.BaseModelSpec
	isClusterScoped bool
	wantMessage     string
}

// acceptedModelStorageCases includes omitted addresses and schemes handled outside claim validation.
func acceptedModelStorageCases() []modelStorageCase {
	const (
		namespacedClaim = "pvc://my-pvc/models/llama"
		clusterClaim    = "pvc://shared:my-pvc/models/llama"
		objectAddress   = "oci://n/ns/b/bucket/o/path"
	)
	return []modelStorageCase{
		{name: "missing spec is accepted", model: nil},
		{name: "missing storage block is accepted", model: &v1beta1.BaseModelSpec{}},
		{
			name:  "missing storage address is accepted",
			model: &v1beta1.BaseModelSpec{Storage: &v1beta1.StorageSpec{}},
		},
		{
			name:  "empty address is accepted",
			model: &v1beta1.BaseModelSpec{Storage: &v1beta1.StorageSpec{StorageUri: ptr.To("")}},
		},
		{
			name:  "unknown address scheme is accepted",
			model: &v1beta1.BaseModelSpec{Storage: &v1beta1.StorageSpec{StorageUri: ptr.To("ftp://models/llama")}},
		},
		{
			name:  "object storage address is accepted",
			model: &v1beta1.BaseModelSpec{Storage: &v1beta1.StorageSpec{StorageUri: ptr.To(objectAddress)}},
		},
		{
			name:  "model hub address is accepted",
			model: &v1beta1.BaseModelSpec{Storage: &v1beta1.StorageSpec{StorageUri: ptr.To("hf://example-model")}},
		},
		{
			name:  "namespaced claim address without prefix is accepted",
			model: &v1beta1.BaseModelSpec{Storage: &v1beta1.StorageSpec{StorageUri: ptr.To(namespacedClaim)}},
		},
		{
			name:            "cluster claim address with prefix is accepted",
			model:           &v1beta1.BaseModelSpec{Storage: &v1beta1.StorageSpec{StorageUri: ptr.To(clusterClaim)}},
			isClusterScoped: true,
		},
		{
			name: "claim address with per-node layout is accepted",
			model: &v1beta1.BaseModelSpec{
				Storage:      &v1beta1.StorageSpec{StorageUri: ptr.To(namespacedClaim)},
				Distribution: ptr.To(v1beta1.DistributionPerNode),
			},
		},
		{
			name: "claim address with empty layout is accepted",
			model: &v1beta1.BaseModelSpec{
				Storage:      &v1beta1.StorageSpec{StorageUri: ptr.To(namespacedClaim)},
				Distribution: ptr.To(v1beta1.Distribution("")),
			},
		},
		{
			name: "sharded layout with object storage is accepted",
			model: &v1beta1.BaseModelSpec{
				Storage:      &v1beta1.StorageSpec{StorageUri: ptr.To(objectAddress)},
				Distribution: ptr.To(v1beta1.DistributionSharded),
			},
		},
	}
}

// refusedModelStorageCases includes inputs that break two rules to check which error reaches the caller.
func refusedModelStorageCases() []modelStorageCase {
	const (
		namespacedClaim = "pvc://my-pvc/models/llama"
		clusterClaim    = "pvc://shared:my-pvc/models/llama"
		brokenClaim     = "pvc://"
	)
	return []modelStorageCase{
		{
			name: "sharded layout with claim address is refused",
			model: &v1beta1.BaseModelSpec{
				Storage:      &v1beta1.StorageSpec{StorageUri: ptr.To(namespacedClaim)},
				Distribution: ptr.To(v1beta1.DistributionSharded),
			},
			wantMessage: "PVC storage URIs are not compatible with distribution=Sharded; use distribution=PerNode (or omit) for pvc:// models",
		},
		{
			name: "sharded layout is refused before the address is parsed",
			model: &v1beta1.BaseModelSpec{
				Storage:      &v1beta1.StorageSpec{StorageUri: ptr.To(brokenClaim)},
				Distribution: ptr.To(v1beta1.DistributionSharded),
			},
			wantMessage: "PVC storage URIs are not compatible with distribution=Sharded; use distribution=PerNode (or omit) for pvc:// models",
		},
		{
			name: "sharded layout is refused for cluster scope",
			model: &v1beta1.BaseModelSpec{
				Storage:      &v1beta1.StorageSpec{StorageUri: ptr.To(clusterClaim)},
				Distribution: ptr.To(v1beta1.DistributionSharded),
			},
			isClusterScoped: true,
			wantMessage:     "PVC storage URIs are not compatible with distribution=Sharded; use distribution=PerNode (or omit) for pvc:// models",
		},
		{
			name:        "unparsable claim address is refused",
			model:       &v1beta1.BaseModelSpec{Storage: &v1beta1.StorageSpec{StorageUri: ptr.To(brokenClaim)}},
			wantMessage: `invalid PVC storage URI "pvc://": invalid PVC storage URI format: missing content after prefix`,
		},
		{
			name:            "unparsable claim address is refused before the scope check",
			model:           &v1beta1.BaseModelSpec{Storage: &v1beta1.StorageSpec{StorageUri: ptr.To(brokenClaim)}},
			isClusterScoped: true,
			wantMessage:     `invalid PVC storage URI "pvc://": invalid PVC storage URI format: missing content after prefix`,
		},
		{
			name:            "cluster model without address prefix is refused",
			model:           &v1beta1.BaseModelSpec{Storage: &v1beta1.StorageSpec{StorageUri: ptr.To(namespacedClaim)}},
			isClusterScoped: true,
			wantMessage:     `ClusterBaseModel PVC URI must specify a namespace (format: pvc://{namespace}:{pvc-name}/{sub-path}), got "pvc://my-pvc/models/llama"`,
		},
		{
			name:        "namespaced model with address prefix is refused",
			model:       &v1beta1.BaseModelSpec{Storage: &v1beta1.StorageSpec{StorageUri: ptr.To(clusterClaim)}},
			wantMessage: `namespaced BaseModel PVC URI must not specify a namespace; the BaseModel's own namespace is used, got "pvc://shared:my-pvc/models/llama"`,
		},
	}
}

func TestValidatePVCStorage_ModelAddressesAndDistribution(t *testing.T) {
	cases := append(acceptedModelStorageCases(), refusedModelStorageCases()...)
	for _, example := range cases {
		t.Run(example.name, func(t *testing.T) {
			validationError := ValidatePVCStorage(example.model, example.isClusterScoped)
			if example.wantMessage == "" && validationError != nil {
				t.Fatalf("unexpected error: %v", validationError)
			}
			if example.wantMessage != "" && validationError == nil {
				t.Fatalf("expected error %q, got nil", example.wantMessage)
			}
			if example.wantMessage != "" && validationError != nil && validationError.Error() != example.wantMessage {
				t.Fatalf("expected error %q, got %q", example.wantMessage, validationError.Error())
			}
		})
	}
}

func TestOneLetterVolumeClaimNamespace(t *testing.T) {
	const address = "pvc://x:weights/models"
	model := &v1beta1.BaseModelSpec{Storage: &v1beta1.StorageSpec{StorageUri: ptr.To(address)}}
	t.Run("cluster model accepts the prefix", func(t *testing.T) {
		if validationError := ValidatePVCStorage(model, true); validationError != nil {
			t.Fatal(validationError)
		}
	})
	t.Run("namespaced model refuses the prefix", func(t *testing.T) {
		const message = `namespaced BaseModel PVC URI must not specify a namespace; the BaseModel's own namespace is used, got "pvc://x:weights/models"`
		if validationError := ValidatePVCStorage(model, false); validationError == nil || validationError.Error() != message {
			t.Fatalf("got %v, want %q", validationError, message)
		}
	})
}
