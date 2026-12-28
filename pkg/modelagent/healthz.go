package modelagent

import (
	"errors"
	"fmt"
	"net/http"
	"os"

	"golang.org/x/sys/unix"
)

type ModelAgentHealthCheck struct {
	modelsRootDir string
	// access checks the permissions of a path. It is unix.Access outside of
	// tests, which replace it to simulate a read-only mount.
	access func(path string, mode uint32) error
}

func NewModelAgentHealthCheck(modelsRootDir string) ModelAgentHealthCheck {
	return ModelAgentHealthCheck{
		modelsRootDir: modelsRootDir,
		access:        unix.Access,
	}
}

func (h ModelAgentHealthCheck) Name() string {
	return "model-agent-health"
}

func (h ModelAgentHealthCheck) Check(_ *http.Request) error {
	// Check if the model root dir exists
	dirInfo, err := os.Stat(h.modelsRootDir)
	if err != nil {
		return err
	}

	// Check if the model root dir is a directory
	if !dirInfo.IsDir() {
		return fmt.Errorf("%s is not a directory", h.modelsRootDir)
	}

	access := h.access
	if access == nil {
		access = unix.Access
	}

	// Check if the model agent can write to the model root dir
	err = access(h.modelsRootDir, unix.W_OK)
	if err == nil {
		return nil
	}

	// A read-only mount is a deliberate setup, typically a shared model store
	// serving local:// models: the agent only stats paths and reads metadata
	// there. Report ready as long as the directory can still be read, so the
	// pod does not stay unready and block DaemonSet rolling updates. Any other
	// error, such as EACCES on a writable file system, is a misconfiguration
	// and still fails the check.
	if errors.Is(err, unix.EROFS) {
		if readErr := access(h.modelsRootDir, unix.R_OK|unix.X_OK); readErr != nil {
			return fmt.Errorf("%s is mounted read-only and is not readable: %w", h.modelsRootDir, readErr)
		}
		return nil
	}
	return fmt.Errorf("%s is not writable: %w", h.modelsRootDir, err)
}
