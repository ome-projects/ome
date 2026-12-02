package storage

import (
	"testing"

	"github.com/stretchr/testify/require"
)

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
