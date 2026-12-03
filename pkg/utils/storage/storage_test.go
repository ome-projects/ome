package storage

import (
	"crypto/sha256"
	"fmt"
	"math/rand"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"sigs.k8s.io/ome/pkg/ociobjectstore"
)

func TestParseOCIStorageURI(t *testing.T) {
	tests := []struct {
		name        string
		uri         string
		want        *OCIStorageComponents
		wantErr     bool
		errContains string
	}{
		{
			name: "valid uri with simple path",
			uri:  "oci://n/myns/b/mybucket/o/mypath",
			want: &OCIStorageComponents{
				Namespace: "myns",
				Bucket:    "mybucket",
				Prefix:    "mypath",
			},
			wantErr: false,
		},
		{
			name: "valid uri with nested path",
			uri:  "oci://n/myns/b/mybucket/o/path/to/my/object",
			want: &OCIStorageComponents{
				Namespace: "myns",
				Bucket:    "mybucket",
				Prefix:    "path/to/my/object",
			},
			wantErr: false,
		},
		{
			name: "valid uri with special characters",
			uri:  "oci://n/my-ns.123/b/my_bucket-123/o/path.with.dots/and-dashes",
			want: &OCIStorageComponents{
				Namespace: "my-ns.123",
				Bucket:    "my_bucket-123",
				Prefix:    "path.with.dots/and-dashes",
			},
			wantErr: false,
		},
		{
			name: "empty namespace is left for the tenancy to fill",
			uri:  "oci://n//b/mybucket/o/mypath",
			want: &OCIStorageComponents{
				Bucket: "mybucket",
				Prefix: "mypath",
			},
			wantErr: false,
		},
		{
			name:        "empty bucket segment",
			uri:         "oci://n/myns/b//o/mypath",
			wantErr:     true,
			errContains: "the OCI storage URI oci://n/myns/b//o/mypath names no bucket",
		},
		{
			name:        "empty object path behind the trailing slash",
			uri:         "oci://n/myns/b/mybucket/o/",
			wantErr:     true,
			errContains: "the OCI storage URI oci://n/myns/b/mybucket/o/ names no object path",
		},
		{
			name:        "missing oci prefix",
			uri:         "n/myns/b/mybucket/o/mypath",
			wantErr:     true,
			errContains: "missing oci:// prefix",
		},
		{
			name:        "missing namespace marker",
			uri:         "oci://myns/b/mybucket/o/mypath",
			wantErr:     true,
			errContains: "invalid OCI storage URI format",
		},
		{
			name:        "missing bucket marker",
			uri:         "oci://n/myns/mybucket/o/mypath",
			wantErr:     true,
			errContains: "invalid OCI storage URI format",
		},
		{
			name:        "missing object marker",
			uri:         "oci://n/myns/b/mybucket/mypath",
			wantErr:     true,
			errContains: "invalid OCI storage URI format",
		},
		{
			name:        "empty uri",
			uri:         "",
			wantErr:     true,
			errContains: "missing oci:// prefix",
		},
		{
			name:        "only prefix",
			uri:         "oci://",
			wantErr:     true,
			errContains: "invalid OCI storage URI format",
		},
		{
			name:        "missing path after object marker",
			uri:         "oci://n/myns/b/mybucket/o",
			wantErr:     true,
			errContains: "invalid OCI storage URI format",
		},
		{
			name:        "invalid order of markers",
			uri:         "oci://b/mybucket/n/myns/o/mypath",
			wantErr:     true,
			errContains: "invalid OCI storage URI format",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseOCIStorageURI(tt.uri)
			if tt.wantErr {
				assert.Error(t, err)
				if tt.errContains != "" {
					assert.Contains(t, err.Error(), tt.errContains)
				}
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

// validatorFor returns the table row's validity check for one storage type.
func validatorFor(t *testing.T, storageType StorageType) func(string) error {
	t.Helper()
	for _, s := range schemes {
		if s.storageType == storageType {
			return s.validate
		}
	}
	t.Fatalf("no scheme row for %s", storageType)
	return nil
}

func TestValidateOCIStorageURI(t *testing.T) {
	tests := []struct {
		name        string
		uri         string
		wantErr     bool
		errContains string
	}{
		{
			name:    "valid uri",
			uri:     "oci://n/myns/b/mybucket/o/mypath",
			wantErr: false,
		},
		{
			name:        "invalid uri",
			uri:         "invalid://uri",
			wantErr:     true,
			errContains: "must start with 'oci://'",
		},
		{
			name:        "empty uri",
			uri:         "",
			wantErr:     true,
			errContains: "must start with 'oci://'",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validatorFor(t, StorageTypeOCI)(tt.uri)
			if tt.wantErr {
				assert.Error(t, err)
				if tt.errContains != "" {
					assert.Contains(t, err.Error(), tt.errContains)
				}
				return
			}
			assert.NoError(t, err)
		})
	}
}

func TestParsePVCStorageURI(t *testing.T) {
	// The model status includes the parser's error message.
	const (
		missingScheme        = "invalid PVC storage URI format: missing pvc:// prefix"
		missingContent       = "invalid PVC storage URI format: missing content after prefix"
		missingSubpath       = "invalid PVC storage URI format: missing subpath"
		emptyNamespace       = "invalid PVC storage URI format: empty namespace before colon"
		emptyClaimAfterColon = "invalid PVC storage URI format: empty PVC name after colon"
		extraColon           = "invalid PVC storage URI format: multiple colons not allowed in namespace:pvc-name"
		missingClaim         = "invalid PVC storage URI format: missing PVC name"
		parentSegment        = "invalid PVC storage URI format: subpath must not contain '..' segments"
	)
	namespace63 := strings.Repeat("a", 63)
	namespace64 := strings.Repeat("a", 64)
	invalidNamespaceMessage := func(namespace string) string {
		return "invalid PVC storage URI format: invalid namespace " + strconv.Quote(namespace) + ` (must be lowercase alphanumeric with hyphens, max 63 chars)`
	}
	tests := []struct {
		name    string
		uri     string
		want    *PVCStorageComponents
		wantErr bool
		message string
	}{
		{
			name: "valid uri without namespace - simple path",
			uri:  "pvc://my-pvc/results",
			want: &PVCStorageComponents{
				Namespace: "",
				PVCName:   "my-pvc",
				SubPath:   "results",
			},
			wantErr: false,
		},
		{
			name: "valid uri without namespace - nested path",
			uri:  "pvc://my-pvc/path/to/results",
			want: &PVCStorageComponents{
				Namespace: "",
				PVCName:   "my-pvc",
				SubPath:   "path/to/results",
			},
			wantErr: false,
		},
		{
			name: "valid uri with namespace using colon separator",
			uri:  "pvc://default:my-pvc/results",
			want: &PVCStorageComponents{
				Namespace: "default",
				PVCName:   "my-pvc",
				SubPath:   "results",
			},
			wantErr: false,
		},
		{
			name: "valid uri with namespace and nested path",
			uri:  "pvc://my-namespace:my-pvc/path/to/results",
			want: &PVCStorageComponents{
				Namespace: "my-namespace",
				PVCName:   "my-pvc",
				SubPath:   "path/to/results",
			},
			wantErr: false,
		},
		{
			name: "valid uri with special characters in pvc name",
			uri:  "pvc://my-pvc-123/path_with-special.chars",
			want: &PVCStorageComponents{
				Namespace: "",
				PVCName:   "my-pvc-123",
				SubPath:   "path_with-special.chars",
			},
			wantErr: false,
		},
		{
			name: "valid uri with namespace and special chars",
			uri:  "pvc://default:my-pvc-123/path_with-special.chars",
			want: &PVCStorageComponents{
				Namespace: "default",
				PVCName:   "my-pvc-123",
				SubPath:   "path_with-special.chars",
			},
			wantErr: false,
		},
		{
			name: "namespace with numbers and hyphens",
			uri:  "pvc://ns-123:pvc-456/model",
			want: &PVCStorageComponents{
				Namespace: "ns-123",
				PVCName:   "pvc-456",
				SubPath:   "model",
			},
			wantErr: false,
		},
		{
			name: "valid uri with ClusterBaseModel use case",
			uri:  "pvc://model-storage:shared-pvc/path/to/models/llama2-7b",
			want: &PVCStorageComponents{
				Namespace: "model-storage",
				PVCName:   "shared-pvc",
				SubPath:   "path/to/models/llama2-7b",
			},
			wantErr: false,
		},
		{
			name:    "invalid namespace with uppercase",
			uri:     "pvc://MyNamespace:my-pvc/models",
			want:    nil,
			wantErr: true,
			message: invalidNamespaceMessage("MyNamespace"),
		},
		{
			name:    "invalid namespace with underscore",
			uri:     "pvc://my_namespace:my-pvc/models",
			want:    nil,
			wantErr: true,
		},
		{
			name:    "namespace starting with hyphen",
			uri:     "pvc://-namespace:my-pvc/models",
			want:    nil,
			wantErr: true,
		},
		{
			name:    "namespace ending with hyphen",
			uri:     "pvc://namespace-:my-pvc/models",
			want:    nil,
			wantErr: true,
		},
		{
			name:    "very long namespace (64 chars)",
			uri:     "pvc://a123456789012345678901234567890123456789012345678901234567890123:my-pvc/models",
			want:    nil,
			wantErr: true,
		},
		{
			name:    "empty namespace before colon",
			uri:     "pvc://:my-pvc/models",
			want:    nil,
			wantErr: true,
			message: emptyNamespace,
		},
		{
			name:    "empty pvc name after colon",
			uri:     "pvc://default:/models",
			want:    nil,
			wantErr: true,
			message: emptyClaimAfterColon,
		},
		{
			name:    "missing pvc prefix",
			uri:     "my-pvc/results",
			want:    nil,
			wantErr: true,
			message: missingScheme,
		},
		{
			name:    "empty uri",
			uri:     "",
			want:    nil,
			wantErr: true,
			message: missingScheme,
		},
		{
			name:    "only prefix",
			uri:     "pvc://",
			want:    nil,
			wantErr: true,
			message: missingContent,
		},
		{
			name:    "empty pvc name",
			uri:     "pvc:///results",
			want:    nil,
			wantErr: true,
			message: missingClaim,
		},
		{
			name:    "empty subpath",
			uri:     "pvc://my-pvc/",
			want:    nil,
			wantErr: true,
			message: missingSubpath,
		},
		{
			name:    "empty subpath with namespace",
			uri:     "pvc://default:my-pvc/",
			want:    nil,
			wantErr: true,
			message: missingSubpath,
		},
		{
			name:    "subpath with .. traversal rejected",
			uri:     "pvc://my-pvc/../etc/passwd",
			want:    nil,
			wantErr: true,
			message: parentSegment,
		},
		{
			name:    "subpath with .. nested rejected",
			uri:     "pvc://my-pvc/models/../../etc/passwd",
			want:    nil,
			wantErr: true,
		},
		{
			name: "subpath containing 'foo..bar' allowed (only literal '..' segment is rejected)",
			uri:  "pvc://my-pvc/foo..bar",
			want: &PVCStorageComponents{PVCName: "my-pvc", SubPath: "foo..bar"},
		},
		{
			name:    "only pvc name provided",
			uri:     "pvc://my-pvc",
			want:    nil,
			wantErr: true,
			message: missingSubpath,
		},
		{
			name:    "only namespace and pvc provided",
			uri:     "pvc://default:my-pvc",
			want:    nil,
			wantErr: true,
		},
		{
			name:    "invalid uri - wrong scheme",
			uri:     "oci://my-pvc/results",
			want:    nil,
			wantErr: true,
			message: missingScheme,
		},
		{
			name:    "multiple colons in namespace:pvc part",
			uri:     "pvc://ns:pvc:extra/path",
			want:    nil,
			wantErr: true,
			message: extraColon,
		},
		{
			name:    "refusal of namespaced claim without slash names the missing subpath",
			uri:     "pvc://ns:pvc:extra",
			wantErr: true,
			message: missingSubpath,
		},
		{
			name:    "refusal of empty namespace wins over empty subpath",
			uri:     "pvc://:my-pvc/",
			wantErr: true,
			message: emptyNamespace,
		},
		{
			name:    "refusal of empty claim wins over bad namespace",
			uri:     "pvc://UPPER:/models",
			wantErr: true,
			message: emptyClaimAfterColon,
		},
		{
			name:    "refusal of two colons wins over bad namespace",
			uri:     "pvc://UPPER:a:b/models",
			wantErr: true,
			message: extraColon,
		},
		{
			name:    "refusal of bad namespace wins over parent segment",
			uri:     "pvc://UPPER:pvc/../models",
			wantErr: true,
			message: invalidNamespaceMessage("UPPER"),
		},
		{
			name:    "refusal of long namespace names the namespace",
			uri:     "pvc://" + namespace64 + ":my-pvc/models",
			wantErr: true,
			message: invalidNamespaceMessage(namespace64),
		},
		{
			name:    "refusal of empty claim wins over empty subpath",
			uri:     "pvc:///",
			wantErr: true,
			message: missingClaim,
		},
		{
			name:    "refusal of bare parent segment names the traversal",
			uri:     "pvc://my-pvc/..",
			wantErr: true,
			message: parentSegment,
		},
		{
			name:    "refusal of trailing parent segment names the traversal",
			uri:     "pvc://my-pvc/a/..",
			wantErr: true,
			message: parentSegment,
		},
		{
			name:    "claim keeps uppercase since only the namespace is checked",
			uri:     "pvc://MyClaim/models",
			want:    &PVCStorageComponents{PVCName: "MyClaim", SubPath: "models"},
			wantErr: false,
		},
		{
			name:    "namespaced claim keeps uppercase since only the namespace is checked",
			uri:     "pvc://default:MyClaim/models",
			want:    &PVCStorageComponents{Namespace: "default", PVCName: "MyClaim", SubPath: "models"},
			wantErr: false,
		},
		{
			name:    "subpath keeps a colon since only the first part is split",
			uri:     "pvc://my-pvc/a:b/c",
			want:    &PVCStorageComponents{PVCName: "my-pvc", SubPath: "a:b/c"},
			wantErr: false,
		},
		{
			name:    "namespaced subpath keeps a colon",
			uri:     "pvc://default:my-pvc/a:b",
			want:    &PVCStorageComponents{Namespace: "default", PVCName: "my-pvc", SubPath: "a:b"},
			wantErr: false,
		},
		{
			name:    "subpath keeps an empty segment",
			uri:     "pvc://my-pvc/a//b",
			want:    &PVCStorageComponents{PVCName: "my-pvc", SubPath: "a//b"},
			wantErr: false,
		},
		{
			name: "subpath keeps its first and last slash",
			uri:  "pvc://claim//weights/",
			want: &PVCStorageComponents{PVCName: "claim", SubPath: "/weights/"},
		},
		{
			name:    "namespace of 63 characters is accepted",
			uri:     "pvc://" + namespace63 + ":my-pvc/models",
			want:    &PVCStorageComponents{Namespace: namespace63, PVCName: "my-pvc", SubPath: "models"},
			wantErr: false,
		},
		{
			name:    "single character namespace is accepted",
			uri:     "pvc://a:my-pvc/models",
			want:    &PVCStorageComponents{Namespace: "a", PVCName: "my-pvc", SubPath: "models"},
			wantErr: false,
		},
		{
			name:    "subpath of three dots is accepted",
			uri:     "pvc://my-pvc/...",
			want:    &PVCStorageComponents{PVCName: "my-pvc", SubPath: "..."},
			wantErr: false,
		},
		{
			name:    "subpath with dot segments is accepted",
			uri:     "pvc://my-pvc/./models",
			want:    &PVCStorageComponents{PVCName: "my-pvc", SubPath: "./models"},
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParsePVCStorageURI(tt.uri)
			if (err != nil) != tt.wantErr {
				t.Errorf("ParsePVCStorageURI() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if tt.message != "" && (err == nil || err.Error() != tt.message) {
				t.Errorf("ParsePVCStorageURI() error = %v, want %q", err, tt.message)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("ParsePVCStorageURI() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestClaimAddressWithEmptyNamespace(t *testing.T) {
	const message = "invalid PVC storage URI format: empty namespace before colon"
	for _, address := range []string{"pvc://:/weights", "pvc://:a:b/weights"} {
		t.Run(address, func(t *testing.T) {
			claim, parseError := ParsePVCStorageURI(address)
			if claim != nil || parseError == nil || parseError.Error() != message {
				t.Errorf("%q returned (%v, %v), want (nil, %q)", address, claim, parseError, message)
			}
		})
	}
}

func TestIsValidNamespace(t *testing.T) {
	tests := []struct {
		name      string
		namespace string
		want      bool
	}{
		{
			name:      "valid simple namespace",
			namespace: "default",
			want:      true,
		},
		{
			name:      "valid namespace with hyphens",
			namespace: "my-namespace",
			want:      true,
		},
		{
			name:      "valid namespace with numbers",
			namespace: "ns123",
			want:      true,
		},
		{
			name:      "valid namespace with hyphens and numbers",
			namespace: "test-123-namespace",
			want:      true,
		},
		{
			name:      "valid single character",
			namespace: "a",
			want:      true,
		},
		{
			name:      "valid 63 characters",
			namespace: "a123456789012345678901234567890123456789012345678901234567890a",
			want:      true,
		},
		{
			name:      "invalid empty",
			namespace: "",
			want:      false,
		},
		{
			name:      "invalid uppercase",
			namespace: "MyNamespace",
			want:      false,
		},
		{
			name:      "invalid underscore",
			namespace: "my_namespace",
			want:      false,
		},
		{
			name:      "invalid dot",
			namespace: "my.namespace",
			want:      false,
		},
		{
			name:      "invalid starting with hyphen",
			namespace: "-namespace",
			want:      false,
		},
		{
			name:      "invalid ending with hyphen",
			namespace: "namespace-",
			want:      false,
		},
		{
			name:      "invalid too long (64 chars)",
			namespace: "a1234567890123456789012345678901234567890123456789012345678901234",
			want:      false,
		},
		{
			name:      "invalid special characters",
			namespace: "name@space",
			want:      false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := isValidNamespace(tt.namespace)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestInvalidNamespaceAppearsQuoted(t *testing.T) {
	const prefix = "invalid PVC storage URI format: invalid namespace "
	const suffix = " (must be lowercase alphanumeric with hyphens, max 63 chars)"
	tests := []struct{ namespace, quoted string }{
		{`a"b`, `"a\"b"`},
		{"a\nb", `"a\nb"`},
	}
	for _, example := range tests {
		address := "pvc://" + example.namespace + ":claim/weights"
		claim, parseError := ParsePVCStorageURI(address)
		want := prefix + example.quoted + suffix
		if claim != nil || parseError == nil || parseError.Error() != want {
			t.Errorf("%q returned (%v, %v), want (nil, %q)", address, claim, parseError, want)
		}
	}
}

func TestGetStorageType(t *testing.T) {
	tests := []struct {
		name        string
		uri         string
		want        StorageType
		wantErr     bool
		errContains string
	}{
		{
			name: "oci storage",
			uri:  "oci://n/myns/b/mybucket/o/mypath",
			want: StorageTypeOCI,
		},
		{
			name: "pvc storage",
			uri:  "pvc://my-pvc/mypath",
			want: StorageTypePVC,
		},
		{
			name: "vendor storage",
			uri:  "vendor://openai/models/gpt-4",
			want: StorageTypeVendor,
		},
		{
			name: "hugging face storage",
			uri:  "hf://meta-llama/Llama-3-70B-Instruct",
			want: StorageTypeHuggingFace,
		},
		{
			name: "hugging face storage with branch",
			uri:  "hf://meta-llama/Llama-3-70B-Instruct@experimental",
			want: StorageTypeHuggingFace,
		},
		{
			name: "s3 storage",
			uri:  "s3://my-bucket/my-prefix",
			want: StorageTypeS3,
		},
		{
			name: "azure storage",
			uri:  "az://myaccount/mycontainer/myblob",
			want: StorageTypeAzure,
		},
		{
			name: "gcs storage",
			uri:  "gs://my-bucket/my-object",
			want: StorageTypeGCS,
		},
		{
			name: "github storage",
			uri:  "github://owner/repo",
			want: StorageTypeGitHub,
		},
		{
			name:        "unknown storage type",
			uri:         "unknown://something",
			wantErr:     true,
			errContains: "unknown storage type",
		},
		{
			name:        "empty uri",
			uri:         "",
			wantErr:     true,
			errContains: "unknown storage type",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := GetStorageType(tt.uri)
			if tt.wantErr {
				assert.Error(t, err)
				if tt.errContains != "" {
					assert.Contains(t, err.Error(), tt.errContains)
				}
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestValidateStorageURI(t *testing.T) {
	tests := []struct {
		name    string
		uri     string
		wantErr bool
	}{
		{
			name:    "valid oci uri",
			uri:     "oci://n/myns/b/mybucket/o/mypath",
			wantErr: false,
		},
		{
			name:    "valid pvc uri without namespace",
			uri:     "pvc://my-pvc/data",
			wantErr: false,
		},
		{
			name:    "valid pvc uri with namespace",
			uri:     "pvc://default:my-pvc/data",
			wantErr: false,
		},
		{
			name:    "valid vendor uri",
			uri:     "vendor://openai/models/gpt-4",
			wantErr: false,
		},
		{
			name:    "valid hugging face uri - with model ID only",
			uri:     "hf://meta-llama/Llama-3-70B-Instruct",
			wantErr: false,
		},
		{
			name:    "valid hugging face uri - with model ID and branch",
			uri:     "hf://meta-llama/Llama-3-70B-Instruct@experimental",
			wantErr: false,
		},
		{
			name:    "invalid oci uri - missing object label",
			uri:     "oci://n/myns/b/mybucket",
			wantErr: true,
		},
		{
			name:    "invalid pvc uri - missing subpath without namespace",
			uri:     "pvc://my-pvc",
			wantErr: true,
		},
		{
			name:    "invalid pvc uri - missing subpath with namespace",
			uri:     "pvc://default:my-pvc",
			wantErr: true,
		},
		{
			name:    "invalid pvc uri - empty subpath",
			uri:     "pvc://my-pvc/",
			wantErr: true,
		},
		{
			name:    "invalid hugging face uri",
			uri:     "hf://",
			wantErr: true,
		},
		{
			name:    "unknown storage type",
			uri:     "unknown://data",
			wantErr: true,
		},
		{
			name:    "empty uri",
			uri:     "",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateStorageURI(tt.uri)
			if (err != nil) != tt.wantErr {
				t.Errorf("ValidateStorageURI() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

// The agent validates a storage URI before it parses it, so the validator
// must accept every OCI form the parser reads and refuse every form it does
// not. The rows are the documented forms and their malformed neighbours.
func TestValidateStorageURIAgreesWithNewObjectURIOnOCIForms(t *testing.T) {
	forms := []struct {
		name     string
		uri      string
		accepted bool
	}{
		{name: "namespace, bucket and object path", uri: "oci://n/myns/b/mybucket/o/models/v1", accepted: true},
		{name: "namespace and bucket with no object path", uri: "oci://n/myns/b/mybucket/o", accepted: true},
		{name: "namespace and bucket with an empty object path", uri: "oci://n/myns/b/mybucket/o/", accepted: true},
		{name: "namespace at a region, bucket and prefix", uri: "oci://myns@us-phoenix-1/mybucket/models", accepted: true},
		{name: "namespace at a region and bucket", uri: "oci://myns@us-phoenix-1/mybucket", accepted: true},
		{name: "bucket and prefix", uri: "oci://mybucket/models", accepted: true},
		{name: "bucket only", uri: "oci://mybucket", accepted: true},
		{name: "scheme only", uri: "oci://", accepted: false},
		{name: "namespace and bucket without the object label", uri: "oci://n/myns/b/mybucket", accepted: false},
		{name: "unknown label after the bucket", uri: "oci://n/myns/b/mybucket/x/extra", accepted: false},
		{name: "namespace at a region without a bucket", uri: "oci://myns@us-phoenix-1", accepted: false},
	}
	for _, form := range forms {
		t.Run(form.name, func(t *testing.T) {
			_, parseErr := NewObjectURI(form.uri)
			if (parseErr == nil) != form.accepted {
				t.Fatalf("NewObjectURI(%q) error = %v, want accepted %v", form.uri, parseErr, form.accepted)
			}
			validateErr := ValidateStorageURI(form.uri)
			if (validateErr == nil) != form.accepted {
				t.Fatalf("ValidateStorageURI(%q) error = %v, want accepted %v", form.uri, validateErr, form.accepted)
			}
		})
	}
}

func TestParseVendorStorageURI(t *testing.T) {
	tests := []struct {
		name        string
		uri         string
		want        *VendorStorageComponents
		wantErr     bool
		errContains string
	}{
		{
			name: "valid uri with openai model",
			uri:  "vendor://openai/models/gpt-4",
			want: &VendorStorageComponents{
				VendorName:   "openai",
				ResourceType: "models",
				ResourcePath: "gpt-4",
			},
			wantErr: false,
		},
		{
			name: "valid uri with azure embeddings",
			uri:  "vendor://azure/embeddings/text-embedding-ada-002",
			want: &VendorStorageComponents{
				VendorName:   "azure",
				ResourceType: "embeddings",
				ResourcePath: "text-embedding-ada-002",
			},
			wantErr: false,
		},
		{
			name: "valid uri with nested path",
			uri:  "vendor://anthropic/models/v2/claude-2",
			want: &VendorStorageComponents{
				VendorName:   "anthropic",
				ResourceType: "models",
				ResourcePath: "v2/claude-2",
			},
			wantErr: false,
		},
		{
			name:        "missing vendor prefix",
			uri:         "openai/models/gpt-4",
			wantErr:     true,
			errContains: "missing vendor:// prefix",
		},
		{
			name:        "empty uri",
			uri:         "",
			wantErr:     true,
			errContains: "missing vendor:// prefix",
		},
		{
			name:        "only prefix",
			uri:         "vendor://",
			wantErr:     true,
			errContains: "missing vendor name",
		},
		{
			name:        "missing resource type",
			uri:         "vendor://openai",
			wantErr:     true,
			errContains: "invalid vendor storage URI format",
		},
		{
			name:        "missing resource path",
			uri:         "vendor://openai/models",
			wantErr:     true,
			errContains: "invalid vendor storage URI format",
		},
		{
			name:        "empty vendor name",
			uri:         "vendor:///models/gpt-4",
			wantErr:     true,
			errContains: "invalid vendor storage URI format",
		},
		{
			name:        "empty resource type",
			uri:         "vendor://openai//gpt-4",
			wantErr:     true,
			errContains: "invalid vendor storage URI format",
		},
		{
			name:        "empty resource path",
			uri:         "vendor://openai/models/",
			wantErr:     true,
			errContains: "invalid vendor storage URI format",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseVendorStorageURI(tt.uri)
			if tt.wantErr {
				assert.Error(t, err)
				if tt.errContains != "" {
					assert.Contains(t, err.Error(), tt.errContains)
				}
				return
			}
			assert.NoError(t, err)
			assert.True(t, reflect.DeepEqual(got, tt.want), "expected %+v but got %+v", tt.want, got)
		})
	}
}

func TestValidateVendorStorageURI(t *testing.T) {
	tests := []struct {
		name        string
		uri         string
		wantErr     bool
		errContains string
	}{
		{
			name:    "valid uri",
			uri:     "vendor://openai/models/gpt-4",
			wantErr: false,
		},
		{
			name:        "invalid uri",
			uri:         "vendor://openai",
			wantErr:     true,
			errContains: "invalid vendor storage URI format",
		},
		{
			name:        "empty uri",
			uri:         "",
			wantErr:     true,
			errContains: "missing vendor:// prefix",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validatorFor(t, StorageTypeVendor)(tt.uri)
			if tt.wantErr {
				assert.Error(t, err)
				if tt.errContains != "" {
					assert.Contains(t, err.Error(), tt.errContains)
				}
				return
			}
			assert.NoError(t, err)
		})
	}
}

func TestParseHuggingFaceStorageURI(t *testing.T) {
	tests := []struct {
		name        string
		uri         string
		want        *HuggingFaceStorageComponents
		wantErr     bool
		errContains string
	}{
		{
			name: "valid uri with model ID only",
			uri:  "hf://meta-llama/Llama-3-70B-Instruct",
			want: &HuggingFaceStorageComponents{
				ModelID: "meta-llama/Llama-3-70B-Instruct",
				Branch:  "main", // Default branch
			},
			wantErr: false,
		},
		{
			name: "valid uri with model ID and branch",
			uri:  "hf://meta-llama/Llama-3-70B-Instruct@alternative",
			want: &HuggingFaceStorageComponents{
				ModelID: "meta-llama/Llama-3-70B-Instruct",
				Branch:  "alternative",
			},
			wantErr: false,
		},
		{
			name: "valid uri with organization and model name",
			uri:  "hf://mistralai/Mixtral-8x7B-Instruct-v0.1",
			want: &HuggingFaceStorageComponents{
				ModelID: "mistralai/Mixtral-8x7B-Instruct-v0.1",
				Branch:  "main", // Default branch
			},
			wantErr: false,
		},
		{
			name: "valid uri with special characters",
			uri:  "hf://user-name/model-version_3.1@dev-branch",
			want: &HuggingFaceStorageComponents{
				ModelID: "user-name/model-version_3.1",
				Branch:  "dev-branch",
			},
			wantErr: false,
		},
		{
			name:        "missing hf prefix",
			uri:         "meta-llama/Llama-3-70B-Instruct",
			wantErr:     true,
			errContains: "missing hf:// prefix",
		},
		{
			name:        "empty uri",
			uri:         "",
			wantErr:     true,
			errContains: "missing hf:// prefix",
		},
		{
			name:        "only prefix",
			uri:         "hf://",
			wantErr:     true,
			errContains: "missing model ID",
		},
		{
			name:        "empty model ID",
			uri:         "hf://@main",
			wantErr:     true,
			errContains: "model ID cannot be empty",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseHuggingFaceStorageURI(tt.uri)
			if tt.wantErr {
				assert.Error(t, err)
				if tt.errContains != "" {
					assert.Contains(t, err.Error(), tt.errContains)
				}
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestValidateHuggingFaceStorageURI(t *testing.T) {
	tests := []struct {
		name        string
		uri         string
		wantErr     bool
		errContains string
	}{
		{
			name:    "valid uri with model ID only",
			uri:     "hf://meta-llama/Llama-3-70B-Instruct",
			wantErr: false,
		},
		{
			name:    "valid uri with model ID and branch",
			uri:     "hf://meta-llama/Llama-3-70B-Instruct@alternative",
			wantErr: false,
		},
		{
			name:        "invalid uri",
			uri:         "invalid://uri",
			wantErr:     true,
			errContains: "missing hf:// prefix",
		},
		{
			name:        "empty uri",
			uri:         "",
			wantErr:     true,
			errContains: "missing hf:// prefix",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validatorFor(t, StorageTypeHuggingFace)(tt.uri)
			if tt.wantErr {
				assert.Error(t, err)
				if tt.errContains != "" {
					assert.Contains(t, err.Error(), tt.errContains)
				}
				return
			}
			assert.NoError(t, err)
		})
	}
}

func TestNewObjectURI(t *testing.T) {
	tests := []struct {
		name        string
		uri         string
		expect      *ociobjectstore.ObjectURI
		wantErr     bool
		errContains string
	}{
		// Hugging Face URIs
		{
			name: "valid hugging face uri with model ID only",
			uri:  "hf://meta-llama/Llama-3-70B-Instruct",
			expect: &ociobjectstore.ObjectURI{
				Namespace:  "huggingface",
				BucketName: "meta-llama/Llama-3-70B-Instruct",
				Prefix:     "main", // Default branch when not specified
			},
			wantErr: false,
		},
		{
			name: "valid hugging face uri with model ID and branch",
			uri:  "hf://meta-llama/Llama-3-70B-Instruct@experimental",
			expect: &ociobjectstore.ObjectURI{
				Namespace:  "huggingface",
				BucketName: "meta-llama/Llama-3-70B-Instruct",
				Prefix:     "experimental", // Specified branch
			},
			wantErr: false,
		},
		{
			name:        "invalid hugging face uri - empty model ID",
			uri:         "hf://@branch",
			wantErr:     true,
			errContains: "model ID cannot be empty",
		},
		// OCI URIs
		{
			name:    "valid n/namespace/b/bucket/o/prefix",
			uri:     "oci://n/myns/b/mybucket/o/myprefix",
			expect:  &ociobjectstore.ObjectURI{Namespace: "myns", BucketName: "mybucket", Prefix: "myprefix"},
			wantErr: false,
		},
		{
			name:    "valid n/namespace/b/bucket/o/multi/level/prefix",
			uri:     "oci://n/myns/b/mybucket/o/dir1/dir2/file.txt",
			expect:  &ociobjectstore.ObjectURI{Namespace: "myns", BucketName: "mybucket", Prefix: "dir1/dir2/file.txt"},
			wantErr: false,
		},
		{
			name:    "valid namespace@region/bucket/prefix",
			uri:     "oci://myns@us-phoenix-1/mybucket/myprefix",
			expect:  &ociobjectstore.ObjectURI{Namespace: "myns", Region: "us-phoenix-1", BucketName: "mybucket", Prefix: "myprefix"},
			wantErr: false,
		},
		{
			name:    "valid namespace@region/bucket with no prefix",
			uri:     "oci://myns@us-phoenix-1/mybucket",
			expect:  &ociobjectstore.ObjectURI{Namespace: "myns", Region: "us-phoenix-1", BucketName: "mybucket", Prefix: ""},
			wantErr: false,
		},
		{
			name:    "valid bucket/prefix (no namespace/region)",
			uri:     "oci://mybucket/myprefix",
			expect:  &ociobjectstore.ObjectURI{Namespace: "", Region: "", BucketName: "mybucket", Prefix: "myprefix"},
			wantErr: false,
		},
		{
			name:    "valid bucket only (no namespace/region/prefix)",
			uri:     "oci://mybucket",
			expect:  &ociobjectstore.ObjectURI{Namespace: "", Region: "", BucketName: "mybucket", Prefix: ""},
			wantErr: false,
		},
		{
			name:        "missing oci scheme",
			uri:         "n/myns/b/mybucket/o/myprefix",
			wantErr:     true,
			errContains: "unknown storage type",
		},
		{
			name:        "malformed n/namespace/b/bucket/o (too short)",
			uri:         "oci://n/myns/b/mybucket",
			wantErr:     true,
			errContains: "invalid OCI URI format",
		},
		{
			name:        "malformed n/namespace/b/bucket/x/extra",
			uri:         "oci://n/myns/b/mybucket/x/extra",
			wantErr:     true,
			errContains: "invalid OCI URI format",
		},
		{
			name:        "namespace@region missing bucket",
			uri:         "oci://myns@us-phoenix-1",
			wantErr:     true,
			errContains: "names no bucket",
		},
		{
			name:        "empty string",
			uri:         "",
			wantErr:     true,
			errContains: "unknown storage type",
		},
		{
			name:        "oci:// only",
			uri:         "oci://",
			wantErr:     true,
			errContains: "names no bucket",
		},
		{
			name:        "n/namespace/b/bucket/o/prefix with an empty bucket",
			uri:         "oci://n/myns/b//o/myprefix",
			wantErr:     true,
			errContains: "the OCI storage URI oci://n/myns/b//o/myprefix names no bucket",
		},
		{
			name:    "oci://n/namespace/b/bucket/o/ (empty prefix)",
			uri:     "oci://n/myns/b/mybucket/o/",
			expect:  &ociobjectstore.ObjectURI{Namespace: "myns", BucketName: "mybucket", Prefix: ""},
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := NewObjectURI(tt.uri)
			if tt.wantErr {
				assert.Error(t, err, "expected error")
				if tt.errContains != "" {
					assert.Contains(t, err.Error(), tt.errContains)
				}
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, tt.expect, got)
		})
	}
}

func TestParseS3StorageURI(t *testing.T) {
	tests := []struct {
		name        string
		uri         string
		want        *S3StorageComponents
		wantErr     bool
		errContains string
	}{
		{
			name: "valid uri with bucket and prefix",
			uri:  "s3://my-bucket/path/to/object",
			want: &S3StorageComponents{
				Bucket: "my-bucket",
				Prefix: "path/to/object",
				Region: "",
			},
			wantErr: false,
		},
		{
			name: "valid uri with bucket only",
			uri:  "s3://my-bucket",
			want: &S3StorageComponents{
				Bucket: "my-bucket",
				Prefix: "",
				Region: "",
			},
			wantErr: false,
		},
		{
			name: "valid uri with region",
			uri:  "s3://my-bucket@us-east-1/path/to/object",
			want: &S3StorageComponents{
				Bucket: "my-bucket",
				Prefix: "path/to/object",
				Region: "us-east-1",
			},
			wantErr: false,
		},
		{
			name:        "missing s3 prefix",
			uri:         "my-bucket/object",
			wantErr:     true,
			errContains: "missing s3:// prefix",
		},
		{
			name:        "empty uri",
			uri:         "",
			wantErr:     true,
			errContains: "missing s3:// prefix",
		},
		{
			name:        "only prefix",
			uri:         "s3://",
			wantErr:     true,
			errContains: "missing bucket name",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseS3StorageURI(tt.uri)
			if tt.wantErr {
				assert.Error(t, err)
				if tt.errContains != "" {
					assert.Contains(t, err.Error(), tt.errContains)
				}
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestParseAzureStorageURI(t *testing.T) {
	tests := []struct {
		name        string
		uri         string
		want        *AzureStorageComponents
		wantErr     bool
		errContains string
	}{
		{
			name: "valid uri with simple format",
			uri:  "az://myaccount/mycontainer/path/to/blob",
			want: &AzureStorageComponents{
				AccountName:   "myaccount",
				ContainerName: "mycontainer",
				BlobPath:      "path/to/blob",
			},
			wantErr: false,
		},
		{
			name: "valid uri with blob endpoint format",
			uri:  "az://myaccount.blob.core.windows.net/mycontainer/path/to/blob",
			want: &AzureStorageComponents{
				AccountName:   "myaccount",
				ContainerName: "mycontainer",
				BlobPath:      "path/to/blob",
			},
			wantErr: false,
		},
		{
			name: "valid uri without blob path",
			uri:  "az://myaccount/mycontainer",
			want: &AzureStorageComponents{
				AccountName:   "myaccount",
				ContainerName: "mycontainer",
				BlobPath:      "",
			},
			wantErr: false,
		},
		{
			name:        "missing container",
			uri:         "az://myaccount",
			wantErr:     true,
			errContains: "missing container name",
		},
		{
			name:        "empty uri",
			uri:         "",
			wantErr:     true,
			errContains: "missing az:// prefix",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseAzureStorageURI(tt.uri)
			if tt.wantErr {
				assert.Error(t, err)
				if tt.errContains != "" {
					assert.Contains(t, err.Error(), tt.errContains)
				}
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestParseGCSStorageURI(t *testing.T) {
	tests := []struct {
		name        string
		uri         string
		want        *GCSStorageComponents
		wantErr     bool
		errContains string
	}{
		{
			name: "valid uri with bucket and object",
			uri:  "gs://my-bucket/path/to/object",
			want: &GCSStorageComponents{
				Bucket: "my-bucket",
				Object: "path/to/object",
			},
			wantErr: false,
		},
		{
			name: "valid uri with bucket only",
			uri:  "gs://my-bucket",
			want: &GCSStorageComponents{
				Bucket: "my-bucket",
				Object: "",
			},
			wantErr: false,
		},
		{
			name:        "missing gs prefix",
			uri:         "my-bucket/object",
			wantErr:     true,
			errContains: "missing gs:// prefix",
		},
		{
			name:        "empty bucket",
			uri:         "gs://",
			wantErr:     true,
			errContains: "missing bucket name",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseGCSStorageURI(tt.uri)
			if tt.wantErr {
				assert.Error(t, err)
				if tt.errContains != "" {
					assert.Contains(t, err.Error(), tt.errContains)
				}
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestParseGitHubStorageURI(t *testing.T) {
	tests := []struct {
		name        string
		uri         string
		want        *GitHubStorageComponents
		wantErr     bool
		errContains string
	}{
		{
			name: "valid uri without tag",
			uri:  "github://owner/repo",
			want: &GitHubStorageComponents{
				Owner:      "owner",
				Repository: "repo",
				Tag:        "latest",
			},
			wantErr: false,
		},
		{
			name: "valid uri with tag",
			uri:  "github://owner/repo@v1.0.0",
			want: &GitHubStorageComponents{
				Owner:      "owner",
				Repository: "repo",
				Tag:        "v1.0.0",
			},
			wantErr: false,
		},
		{
			name:        "missing repository",
			uri:         "github://owner",
			wantErr:     true,
			errContains: "expected owner/repository",
		},
		{
			name:        "empty uri",
			uri:         "github://",
			wantErr:     true,
			errContains: "missing owner/repository",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseGitHubStorageURI(tt.uri)
			if tt.wantErr {
				assert.Error(t, err)
				if tt.errContains != "" {
					assert.Contains(t, err.Error(), tt.errContains)
				}
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

// TestOCIStorageURIFormsByParser locks every OCI URI form against the two
// parsers: the replica agent's (NewObjectURI, the check ValidateStorageURI
// runs) and the fine-tuned adapter injector's (ParseOCIStorageURI). Neither
// reads a URI that names no bucket; the injector also needs an object path,
// since the adapter container downloads one object.
func TestOCIStorageURIFormsByParser(t *testing.T) {
	forms := []struct {
		uri      string
		agent    bool
		injector bool
	}{
		{uri: "oci://n/myns/b/mybucket/o/models/v1", agent: true, injector: true},
		{uri: "oci://n/myns/b/mybucket/o/", agent: true, injector: false},
		{uri: "oci://n/myns/b/mybucket/o", agent: true, injector: false},
		{uri: "oci://n/myns/b/mybucket", agent: false, injector: false},
		{uri: "oci://n/myns/b/mybucket/x/extra", agent: false, injector: false},
		{uri: "oci://n//b/mybucket/o/models", agent: true, injector: true},
		{uri: "oci://n/myns/b//o/models", agent: false, injector: false},
		{uri: "oci://myns@us-phoenix-1/mybucket/models", agent: true, injector: false},
		{uri: "oci://myns@us-phoenix-1/mybucket", agent: true, injector: false},
		{uri: "oci://myns@us-phoenix-1", agent: false, injector: false},
		{uri: "oci://myns@us-phoenix-1//models", agent: false, injector: false},
		{uri: "oci://mybucket/models", agent: true, injector: false},
		{uri: "oci://mybucket", agent: true, injector: false},
		{uri: "oci://my-registry/my-model:v1", agent: true, injector: false},
		{uri: "oci://", agent: false, injector: false},
		{uri: "oci:///models", agent: false, injector: false},
	}
	for _, form := range forms {
		t.Run(form.uri, func(t *testing.T) {
			_, agentErr := NewObjectURI(form.uri)
			if (agentErr == nil) != form.agent {
				t.Errorf("NewObjectURI(%q) error = %v, want accepted %v", form.uri, agentErr, form.agent)
			}
			_, injectorErr := ParseOCIStorageURI(form.uri)
			if (injectorErr == nil) != form.injector {
				t.Errorf("ParseOCIStorageURI(%q) error = %v, want accepted %v", form.uri, injectorErr, form.injector)
			}
		})
	}
}

func TestClaimAddressRecording(t *testing.T) {
	const count = 100000
	const want = "4f29ffa02fdd5bc03d285b21ac5fb2e243e09077de587cb50a1e4997e13bc6b2"
	random := rand.New(rand.NewSource(1))
	digest := sha256.New()
	for index := range count {
		address := recordedClaimAddress(random, index)
		claim, parseError := ParsePVCStorageURI(address)
		if parseError != nil {
			if claim != nil {
				t.Fatalf("%q returned both a claim and an error", address)
			}
			_, _ = fmt.Fprintf(digest, "%q ERR %q\n", address, parseError.Error())
			continue
		}
		if claim == nil {
			t.Fatalf("%q returned neither a claim nor an error", address)
		}
		_, _ = fmt.Fprintf(digest, "%q OK %q %q %q\n", address, claim.Namespace, claim.PVCName, claim.SubPath)
	}
	if got := fmt.Sprintf("%x", digest.Sum(nil)); got != want {
		t.Fatalf("the results for %d storage addresses have digest %s, want %s", count, got, want)
	}
}

// The seed and the order of these choices reproduce the addresses in the recording.
func recordedClaimAddress(random *rand.Rand, index int) string {
	prefixes := [...]string{"pvc://", "pvc://", "pvc://", "pvc://", "pvc://", "", "oci://", "PVC://", "pvc:/", "pvc:///"}
	claims := [...]string{
		"my-pvc", "MyClaim", "", "a", "pvc-123", "default:my-pvc", ":my-pvc", "default:", "ns:pvc:extra",
		"UPPER:pvc", "my_namespace:pvc", "-ns:pvc", "ns-:pvc", "a:b", ":", "a:b:c", "ns:my-pvc", "a:my-pvc",
		"my-namespace:my-pvc", "0ns:pvc", "ns0:pvc", "with space:pvc", "nsé:pvc", "ns.:pvc", "-:pvc", "ns:-",
	}
	separators := [...]string{"/", "/", "/", "", "//"}
	paths := [...]string{
		"models", "a/b/c", "", "..", "../x", "a/../b", "a/..", "...", ".", "./models", "a//b", "a:b",
		"a:b/c", "x/", "/x", "/", "a/./b", "..x", "x..", "a..b", "with space", "deep/nested/path/to/model/files",
		"a/b/../../c",
	}
	switch index % 4 {
	case 0, 1:
		return prefixes[random.Intn(len(prefixes))] + claims[random.Intn(len(claims))] +
			separators[random.Intn(len(separators))] + paths[random.Intn(len(paths))]
	case 2:
		namespace := strings.Repeat("a", 60+random.Intn(8))
		return "pvc://" + namespace + ":my-pvc/" + paths[random.Intn(len(paths))]
	default:
		const alphabet = "abcABC019-:./_ @..é"
		address := make([]byte, random.Intn(41))
		for i := range address {
			address[i] = alphabet[random.Intn(len(alphabet))]
		}
		if random.Intn(2) == 0 {
			return "pvc://" + string(address)
		}
		return string(address)
	}
}

// Blob addresses identify the container and object.

// TestBlobAddressComponents checks where each address form divides the three fields.
func TestBlobAddressComponents(t *testing.T) {
	const endpoint = ".blob.core.windows.net/"
	tests := []struct {
		name, address, account, container, path string
	}{
		{"short address keeps the whole path", "az://store/models//one/../two%2Fthree?x#y/", "store", "models", "/one/../two%2Fthree?x#y/"},
		{"endpoint keeps the whole path", "az://store" + endpoint + "models//one/two/", "store", "models", "/one/two/"},
		{"container ends the short address", "az://store/models", "store", "models", ""},
		{"one byte in each name is enough", "az://a/b", "a", "b", ""},
		{"container ends the endpoint address", "az://store" + endpoint + "models", "store", "models", ""},
		{"short address ends with an empty path", "az://store/models/", "store", "models", ""},
		{"endpoint address ends with an empty path", "az://store" + endpoint + "models/", "store", "models", ""},
		{"endpoint text takes precedence over earlier slashes", "az://store/models/one" + endpoint + "next/two", "store/models/one", "next", "two"},
		{"later endpoint text stays in the path", "az://store" + endpoint + "models/one" + endpoint + "two", "store", "models", "one" + endpoint + "two"},
		{"endpoint spelling is case sensitive", "az://store.BLOB.core.windows.net/models", "store.BLOB.core.windows.net", "models", ""},
		{"other domains stay in the account", "az://store.blob.example.com/models", "store.blob.example.com", "models", ""},
		{"fields keep their spaces", "az:// store / models / ", " store ", " models ", " "},
		{"endpoint text needs its final slash", "az://store/models/one.blob.core.windows.net", "store", "models", "one.blob.core.windows.net"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := ParseAzureStorageURI(test.address)
			require.NoError(t, err)
			want := &AzureStorageComponents{AccountName: test.account, ContainerName: test.container, BlobPath: test.path}
			require.Equal(t, want, got)
		})
	}
}

// TestBlobAddressErrors checks which missing part the parser reports for each spelling.
func TestBlobAddressErrors(t *testing.T) {
	const (
		missingPrefix    = "invalid Azure storage URI format: missing az:// prefix"
		missingAccount   = "invalid Azure storage URI format: missing account name"
		missingContainer = "invalid Azure storage URI format: missing container name"
		requiredNames    = "invalid Azure storage URI format: account name and container name are required"
	)
	tests := []struct{ name, address, message string }{
		{"empty address needs a prefix", "", missingPrefix},
		{"scheme spelling is case sensitive", "AZ://store/models", missingPrefix},
		{"scheme must start the address", "xaz://store/models", missingPrefix},
		{"scheme alone needs an account", "az://", missingAccount},
		{"account alone needs a container", "az://store", missingContainer},
		{"endpoint without a slash needs a container", "az://store.blob.core.windows.net", missingContainer},
		{"short address has an empty account", "az:///models/one", requiredNames},
		{"short address ends after the account slash", "az://store/", requiredNames},
		{"short address has a path but no container", "az://store//one", requiredNames},
		{"slash alone leaves both names empty", "az:///", requiredNames},
		{"endpoint has an empty account", "az://.blob.core.windows.net/models", requiredNames},
		{"endpoint ends before the container", "az://store.blob.core.windows.net/", requiredNames},
		{"a trailing endpoint in the path needs a container", "az://store/models/v1.blob.core.windows.net/", requiredNames},
		{"endpoint has a path but no container", "az://store.blob.core.windows.net//one", requiredNames},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := ParseAzureStorageURI(test.address)
			require.EqualError(t, err, test.message)
			require.Nil(t, got)
		})
	}
}

// Local storage addresses are parsed and validated.

func TestParseLocalStorageURI(t *testing.T) {
	tests := []struct {
		name        string
		uri         string
		want        *LocalStorageComponents
		wantErr     bool
		errContains string
	}{
		{
			name: "valid uri with absolute path",
			uri:  "local:///opt/models/llama",
			want: &LocalStorageComponents{
				Path: "/opt/models/llama",
			},
			wantErr: false,
		},
		{
			name: "valid uri with relative path",
			uri:  "local://./models/gpt",
			want: &LocalStorageComponents{
				Path: "./models/gpt",
			},
			wantErr: false,
		},
		{
			name: "valid uri with home directory path",
			uri:  "local://~/models/bert",
			want: &LocalStorageComponents{
				Path: "~/models/bert",
			},
			wantErr: false,
		},
		{
			name: "valid uri with complex path",
			uri:  "local:///usr/local/share/models/language-models/v1.0",
			want: &LocalStorageComponents{
				Path: "/usr/local/share/models/language-models/v1.0",
			},
			wantErr: false,
		},
		{
			name:        "missing local prefix",
			uri:         "/opt/models/llama",
			wantErr:     true,
			errContains: "missing local:// prefix",
		},
		{
			name:        "empty uri",
			uri:         "",
			wantErr:     true,
			errContains: "missing local:// prefix",
		},
		{
			name:        "only prefix",
			uri:         "local://",
			wantErr:     true,
			errContains: "missing path",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseLocalStorageURI(tt.uri)
			if tt.wantErr {
				assert.Error(t, err)
				if tt.errContains != "" {
					assert.Contains(t, err.Error(), tt.errContains)
				}
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestValidateLocalStorageURI(t *testing.T) {
	tests := []struct {
		name    string
		uri     string
		wantErr bool
	}{
		{
			name:    "valid absolute path",
			uri:     "local:///opt/models/llama",
			wantErr: false,
		},
		{
			name:    "valid relative path",
			uri:     "local://./models/gpt",
			wantErr: false,
		},
		{
			name:    "invalid - missing prefix",
			uri:     "/opt/models/llama",
			wantErr: true,
		},
		{
			name:    "invalid - empty path",
			uri:     "local://",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validatorFor(t, StorageTypeLocal)(tt.uri)
			if tt.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestGetStorageTypeWithLocal(t *testing.T) {
	tests := []struct {
		name    string
		uri     string
		want    StorageType
		wantErr bool
	}{
		{
			name:    "local storage",
			uri:     "local:///opt/models/llama",
			want:    StorageTypeLocal,
			wantErr: false,
		},
		{
			name:    "oci storage",
			uri:     "oci://n/myns/b/mybucket/o/mypath",
			want:    StorageTypeOCI,
			wantErr: false,
		},
		{
			name:    "pvc storage",
			uri:     "pvc://my-pvc/model",
			want:    StorageTypePVC,
			wantErr: false,
		},
		{
			name:    "huggingface storage",
			uri:     "hf://meta-llama/Llama-2-7b",
			want:    StorageTypeHuggingFace,
			wantErr: false,
		},
		{
			name:    "unknown storage",
			uri:     "unknown://something",
			want:    "",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := GetStorageType(tt.uri)
			if tt.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				assert.Equal(t, tt.want, got)
			}
		})
	}
}

func TestValidateStorageURIWithLocal(t *testing.T) {
	tests := []struct {
		name    string
		uri     string
		wantErr bool
	}{
		{
			name:    "valid local storage",
			uri:     "local:///opt/models/llama",
			wantErr: false,
		},
		{
			name:    "valid oci storage",
			uri:     "oci://n/myns/b/mybucket/o/mypath",
			wantErr: false,
		},
		{
			name:    "invalid local storage",
			uri:     "local://",
			wantErr: true,
		},
		{
			name:    "unknown storage type",
			uri:     "unknown://something",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateStorageURI(tt.uri)
			if tt.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestNewObjectURIWithLocal(t *testing.T) {
	tests := []struct {
		name        string
		uri         string
		expect      *ociobjectstore.ObjectURI
		wantErr     bool
		errContains string
	}{
		{
			name: "local storage absolute path",
			uri:  "local:///opt/models/llama",
			expect: &ociobjectstore.ObjectURI{
				Namespace: "local",
				Prefix:    "/opt/models/llama",
			},
			wantErr: false,
		},
		{
			name: "local storage relative path",
			uri:  "local://./models/gpt",
			expect: &ociobjectstore.ObjectURI{
				Namespace: "local",
				Prefix:    "./models/gpt",
			},
			wantErr: false,
		},
		{
			name:        "invalid local storage",
			uri:         "local://",
			wantErr:     true,
			errContains: "missing path",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := NewObjectURI(tt.uri)
			if tt.wantErr {
				assert.Error(t, err)
				if tt.errContains != "" {
					assert.Contains(t, err.Error(), tt.errContains)
				}
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, tt.expect, got)
		})
	}
}
