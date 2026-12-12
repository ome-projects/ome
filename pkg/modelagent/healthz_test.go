package modelagent

import (
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestModelAgentHealthCheck_Name(t *testing.T) {
	healthCheck := NewModelAgentHealthCheck("/some/path")
	assert.Equal(t, "model-agent-health", healthCheck.Name())
}

func TestModelAgentHealthCheck_Check(t *testing.T) {
	// Create a temporary test directory
	tempDir, err := os.MkdirTemp("", "model-agent-health-test")
	require.NoError(t, err)
	defer os.RemoveAll(tempDir)

	tests := []struct {
		name          string
		setupFunc     func() string
		expectedError bool
		errorContains string
	}{
		{
			name: "Valid directory",
			setupFunc: func() string {
				return tempDir
			},
			expectedError: false,
		},
		{
			name: "Directory doesn't exist",
			setupFunc: func() string {
				nonExistentDir := filepath.Join(tempDir, "does-not-exist")
				return nonExistentDir
			},
			expectedError: true,
			errorContains: "no such file or directory",
		},
		{
			name: "Not a directory but a file",
			setupFunc: func() string {
				filePath := filepath.Join(tempDir, "test-file")
				err := os.WriteFile(filePath, []byte("test content"), 0644)
				require.NoError(t, err)
				return filePath
			},
			expectedError: true,
			errorContains: "is not a directory",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := tt.setupFunc()

			healthCheck := NewModelAgentHealthCheck(path)
			err := healthCheck.Check(nil)

			if tt.expectedError {
				assert.Error(t, err)
				if tt.errorContains != "" {
					assert.Contains(t, err.Error(), tt.errorContains)
				}
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestModelAgentHealthCheck_CheckWithRequest(t *testing.T) {
	// Create a temporary test directory
	tempDir, err := os.MkdirTemp("", "model-agent-health-test")
	require.NoError(t, err)
	defer os.RemoveAll(tempDir)

	// Create a mock HTTP request
	req, err := http.NewRequest("GET", "/healthz", nil)
	require.NoError(t, err)

	// Test that the request is properly ignored (the parameter is unused in the implementation)
	healthCheck := NewModelAgentHealthCheck(tempDir)
	err = healthCheck.Check(req)
	assert.NoError(t, err)
}

func TestModelAgentHealthCheck_CheckPermissions(t *testing.T) {
	tempDir := t.TempDir()

	tests := []struct {
		name          string
		writeErr      error
		readErr       error
		expectedErr   error
		errorContains string
	}{
		{
			name: "writable models root",
		},
		{
			name:     "read-only mount that can be read",
			writeErr: unix.EROFS,
		},
		{
			name:          "read-only mount that cannot be read",
			writeErr:      unix.EROFS,
			readErr:       unix.EACCES,
			expectedErr:   unix.EACCES,
			errorContains: "is mounted read-only and is not readable",
		},
		{
			name:          "writable file system without write permission",
			writeErr:      unix.EACCES,
			expectedErr:   unix.EACCES,
			errorContains: "is not writable",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var modes []uint32
			healthCheck := NewModelAgentHealthCheck(tempDir)
			healthCheck.access = func(path string, mode uint32) error {
				assert.Equal(t, tempDir, path)
				modes = append(modes, mode)
				if mode&unix.W_OK != 0 {
					return tt.writeErr
				}
				return tt.readErr
			}

			err := healthCheck.Check(nil)
			if tt.expectedErr == nil {
				assert.NoError(t, err)
			} else {
				require.Error(t, err)
				assert.ErrorIs(t, err, tt.expectedErr)
				assert.Contains(t, err.Error(), tt.errorContains)
			}

			// The read check only runs after a write check that failed
			// because the file system is read-only.
			if tt.writeErr == unix.EROFS {
				assert.Equal(t, []uint32{unix.W_OK, unix.R_OK | unix.X_OK}, modes)
			} else {
				assert.Equal(t, []uint32{unix.W_OK}, modes)
			}
		})
	}
}

func TestModelAgentHealthCheck_CheckDirWithoutWritePermission(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root bypasses directory permission bits")
	}
	dir := filepath.Join(t.TempDir(), "models")
	require.NoError(t, os.Mkdir(dir, 0o555))

	err := NewModelAgentHealthCheck(dir).Check(nil)
	require.Error(t, err)
	assert.ErrorIs(t, err, unix.EACCES)
	assert.Contains(t, err.Error(), "is not writable")
}
