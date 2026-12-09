package kindutil

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
)

// ImageBuildSpec declares a docker-build-and-kind-load action that
// KindSuiteOpts wires into suite startup. ContextDir is relative to
// the repo root; Tag is the local image reference (e.g.
// "fake-serving:v1") that pod specs use.
type ImageBuildSpec struct {
	// ContextDir is the docker build context directory, relative to
	// the repo root. Must contain the Dockerfile named by Dockerfile
	// (default "Dockerfile").
	ContextDir string

	// Tag is the local image tag the build produces. Pod specs use
	// this exact string as image:. No registry prefix.
	Tag string

	// ExtraTags lists additional `docker tag` aliases pointing at the
	// same built image: two image references that map to the same
	// binary, as a ControllerRevision trigger with identical runtime
	// behavior. A node holding one image under several references
	// reports whichever it stored first in Status.ContainerStatuses[*].Image
	// for a container running it, so a roll between two aliases is the
	// retag shape the in-place path confirms by the container's restart
	// rather than by the reported name. Use BuildArgs with two separate
	// ImageBuildSpec entries when the test needs a true content change.
	ExtraTags []string

	// BuildArgs threads `--build-arg KEY=VAL` into the docker build.
	// Two entries sharing the same ContextDir but distinct BuildArgs
	// produce distinct image digests, which is what in-place update
	// tests need so kubelet's runtime-image equality check resolves
	// the post-bump container as different from the pre-bump one.
	BuildArgs map[string]string

	// Dockerfile names the Dockerfile relative to ContextDir. Empty means
	// ContextDir/Dockerfile, the docker default.
	Dockerfile string

	// RequireBuildKit forces DOCKER_BUILDKIT=1 for this build. Set it when
	// the Dockerfile uses BuildKit-only syntax such as RUN --mount; the
	// legacy builder (the harness default) rejects those instructions.
	RequireBuildKit bool
}

// buildCache records builds of fixture directories so suites in one test
// process can reuse an image when its inputs match.
var (
	buildCacheMu sync.Mutex
	buildCache   = make(map[string]string) // cache key (context dir, Dockerfile, build args) → content hash
)

// BuildAndLoadImages builds, tags and loads each image into clusterName in order.
// Docker caches builds with ContextDir ".". For other contexts the harness can
// skip a build when its inputs match an earlier build in this process.
//
// Returns the first error encountered; partial progress is left in
// place (the user can re-run with the offending spec excluded).
func BuildAndLoadImages(ctx context.Context, clusterName string, specs []ImageBuildSpec) error {
	for _, spec := range specs {
		if err := buildAndLoad(ctx, clusterName, spec); err != nil {
			return fmt.Errorf("BuildAndLoadImages: %s: %w", spec.Tag, err)
		}
	}
	return nil
}

// buildAndLoad loads every tag into the cluster, including tags of a cached build.
//
// ContextDir is interpreted relative to the OME repo root so test
// authors can spell the path the way it appears in `git status`,
// regardless of where `go test` is invoked from.
func buildAndLoad(ctx context.Context, clusterName string, spec ImageBuildSpec) error {
	if spec.ContextDir == "" {
		return fmt.Errorf("ContextDir is empty")
	}
	if spec.Tag == "" {
		return fmt.Errorf("Tag is empty")
	}

	absCtx, err := resolveContextDir(spec.ContextDir)
	if err != nil {
		return fmt.Errorf("resolve %s: %w", spec.ContextDir, err)
	}

	if err := buildImage(ctx, spec, absCtx); err != nil {
		return err
	}

	for _, alias := range spec.ExtraTags {
		if err := dockerTag(ctx, spec.Tag, alias); err != nil {
			return err
		}
	}

	loadTags := append([]string{spec.Tag}, spec.ExtraTags...)
	return kindLoad(ctx, clusterName, loadTags)
}

func buildImage(ctx context.Context, spec ImageBuildSpec, absCtx string) error {
	// Docker caches the inputs a recipe reads from the repository root.
	// Walking that directory here would also scan Git data and local build output.
	if filepath.Clean(spec.ContextDir) == "." {
		return dockerBuild(ctx, spec, absCtx)
	}
	hash, err := contextHash(absCtx)
	if err != nil {
		return fmt.Errorf("hash %s: %w", absCtx, err)
	}
	// Fold Dockerfile and BuildArgs into the cache key so two specs over
	// the same ContextDir that differ only by -f or --build-arg both build
	// (otherwise the second skips as cached and resolves to the first's
	// image content, which is exactly what we're trying to avoid for
	// in-place update tests).
	cacheKey := absCtx + "|" + spec.Dockerfile + "|" + buildArgsCacheKey(spec.BuildArgs)

	buildCacheMu.Lock()
	cached, hit := buildCache[cacheKey]
	buildCacheMu.Unlock()

	if !hit || cached != hash {
		if err := dockerBuild(ctx, spec, absCtx); err != nil {
			return err
		}
		buildCacheMu.Lock()
		buildCache[cacheKey] = hash
		buildCacheMu.Unlock()
	}
	return nil
}

// buildArgsCacheKey emits a deterministic flattened form of buildArgs
// so two specs with the same args (in any iteration order) hash to the
// same cache key.
func buildArgsCacheKey(args map[string]string) string {
	if len(args) == 0 {
		return ""
	}
	keys := make([]string, 0, len(args))
	for k := range args {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, k+"="+args[k])
	}
	return strings.Join(parts, ",")
}

// dockerBuildArgv is the argv of `docker build` for one spec. Build args are
// sorted so two specs that differ only in map order produce the same command.
func dockerBuildArgv(contextDir, dockerfile, tag string, buildArgs map[string]string) []string {
	args := []string{"build", "-t", tag}
	keys := make([]string, 0, len(buildArgs))
	for k := range buildArgs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		args = append(args, "--build-arg", k+"="+buildArgs[k])
	}
	if dockerfile != "" {
		args = append(args, "-f", filepath.Join(contextDir, dockerfile))
	}
	return append(args, contextDir)
}

// dockerBuildEnv returns the DOCKER_BUILDKIT assignment to append to the
// build's environment, or "" to leave the caller's value alone. The harness
// defaults to the legacy builder (see dockerBuild on why); a spec that
// needs BuildKit says so and wins over any caller-set value.
func dockerBuildEnv(requireBuildKit bool) string {
	if requireBuildKit {
		return "DOCKER_BUILDKIT=1"
	}
	if os.Getenv("DOCKER_BUILDKIT") == "" {
		return "DOCKER_BUILDKIT=0"
	}
	return ""
}

// dockerBuildEnviron is the build's environment: base plus the DOCKER_BUILDKIT
// assignment dockerBuildEnv chose. exec keeps the last value of a duplicate
// key, so appending is what lets a required BuildKit win over a caller-set
// DOCKER_BUILDKIT=0.
func dockerBuildEnviron(base []string, requireBuildKit bool) []string {
	env := dockerBuildEnv(requireBuildKit)
	if env == "" {
		return base
	}
	return append(append([]string(nil), base...), env)
}

// dockerBuild runs `docker build -t <tag> [--build-arg KEY=VAL ...] [-f <ctx>/<dockerfile>] <contextDir>`.
// The legacy builder (DOCKER_BUILDKIT=0) is the default because it needs no
// buildx component, which not every Docker install ships with (notably
// colima + docker.io upstream). A spec whose Dockerfile needs BuildKit-only
// syntax opts in with RequireBuildKit; otherwise a caller-set DOCKER_BUILDKIT
// wins (daemons on the containerd image store reject the legacy builder, so
// CI exports DOCKER_BUILDKIT=1).
func dockerBuild(ctx context.Context, spec ImageBuildSpec, contextDir string) error {
	argv := dockerBuildArgv(contextDir, spec.Dockerfile, spec.Tag, spec.BuildArgs)
	cmd := exec.CommandContext(ctx, "docker", argv...)
	cmd.Env = dockerBuildEnviron(os.Environ(), spec.RequireBuildKit)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("docker %s: %w (stderr: %s)", strings.Join(argv, " "), err, stderr.String())
	}
	return nil
}

// dockerTag runs `docker tag <src> <dst>`.
func dockerTag(ctx context.Context, src, dst string) error {
	cmd := exec.CommandContext(ctx, "docker", "tag", src, dst)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("docker tag %s %s: %w (stderr: %s)",
			src, dst, err, stderr.String())
	}
	return nil
}

// kindLoad runs `kind load docker-image <tag>... --name <cluster>`.
// Loading multiple tags at once is faster than one-per-call because
// each invocation pays the cluster-state lookup overhead.
func kindLoad(ctx context.Context, clusterName string, tags []string) error {
	args := append([]string{"load", "docker-image"}, tags...)
	args = append(args, "--name", clusterName)
	cmd := exec.CommandContext(ctx, "kind", args...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("kind load docker-image %s --name %s: %w (stderr: %s)",
			strings.Join(tags, " "), clusterName, err, stderr.String())
	}
	return nil
}

// contextHash returns a stable SHA-256 hex digest of every regular
// file under contextDir, plus the relative paths. Drives the
// build-skip optimization; collisions are vanishingly unlikely for
// the small test contexts we hash.
//
// Dotfiles and directories aren't excluded — fake-serving's context
// is small enough that the cost is negligible. If callers add larger
// contexts they should rely on docker's own build cache instead.
func contextHash(contextDir string) (string, error) {
	type fileEntry struct {
		rel  string
		size int64
		mod  int64
	}
	var entries []fileEntry
	err := filepath.WalkDir(contextDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(contextDir, path)
		if err != nil {
			return err
		}
		entries = append(entries, fileEntry{rel: rel, size: info.Size(), mod: info.ModTime().UnixNano()})
		return nil
	})
	if err != nil {
		return "", err
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].rel < entries[j].rel })

	h := sha256.New()
	for _, e := range entries {
		fmt.Fprintf(h, "%s\x00%d\x00%d\n", e.rel, e.size, e.mod)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// resolveContextDir interprets ContextDir as either an absolute path
// or a path relative to the OME repo root, returning an absolute path.
// Detection: repo root is the nearest ancestor with a go.mod whose
// module line matches sigs.k8s.io/ome.
//
// Used by BuildAndLoadImages so tests can spell ContextDir relative
// to the repo (the natural copy-paste path) regardless of where
// `go test` is invoked.
func resolveContextDir(rel string) (string, error) {
	if filepath.IsAbs(rel) {
		return rel, nil
	}
	root, err := RepoRoot()
	if err != nil {
		return "", err
	}
	return filepath.Join(root, rel), nil
}

// RepoRoot walks up from the process's working directory until it finds the
// OME go.mod. Callers that need the repo root must resolve it this way
// rather than from a compile-time source path (e.g. runtime.Caller): a KIND
// suite here runs as a precompiled test binary on a runner whose checkout
// does not live at the path the binary was built under.
func RepoRoot() (string, error) {
	cwd, err := os.Getwd()
	if err != nil {
		return "", err
	}
	dir := cwd
	for {
		if data, err := os.ReadFile(filepath.Join(dir, "go.mod")); err == nil {
			if bytes.Contains(data, []byte("module sigs.k8s.io/ome")) {
				return dir, nil
			}
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("repoRoot: walked up from %s without finding OME go.mod", cwd)
		}
		dir = parent
	}
}
