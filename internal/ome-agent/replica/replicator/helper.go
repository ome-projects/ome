package replicator

import (
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"sync"
	"time"

	"sigs.k8s.io/ome/pkg/xet"

	"sigs.k8s.io/ome/internal/ome-agent/replica/common"
	"sigs.k8s.io/ome/pkg/logging"
)

const (
	ReplicaWorkspacePath = "replica"

	MD5ChecksumAlgorithm       = "md5"
	SHA256ChecksumAlgorithm    = "sha256"
	OCIObjectMD5MetadataKey    = "opc-meta-md5"
	OCIObjectSHA256MetadataKey = "opc-meta-sha256"
)

var getObjectMetadataWithChecksumFunc = GetObjectMetadatWithFileChecksum

type hfDownloadOptions struct {
	DownloadTimeout      time.Duration
	StaleProgressTimeout time.Duration
	// ProgressLogInterval is the time between two progress log lines; zero logs none.
	ProgressLogInterval          time.Duration
	ProgressCallbackThrottleTime time.Duration
}

type hfSnapshotDownloadResult struct {
	path string
	err  error
}

type hfDownloadProgressSnapshot struct {
	completedBytes            uint64
	completedFiles            uint32
	currentFileCompletedBytes uint64
}

// downloadSnapshotWithTimeouts downloads the snapshot under the overall timeout and the
// stale-progress timeout, and logs its progress every ProgressLogInterval. The progress
// handler is installed only when the stale-progress guard or the progress log is on.
func downloadSnapshotWithTimeouts(
	hubClient HubClient,
	req *xet.SnapshotRequest,
	opts hfDownloadOptions,
	logger logging.Interface,
) (string, error) {
	ctx := context.Background()
	cancel := func() {}
	if opts.DownloadTimeout > 0 {
		var timeoutCancel context.CancelFunc
		ctx, timeoutCancel = context.WithTimeout(ctx, opts.DownloadTimeout)
		cancel = timeoutCancel
	}
	defer cancel()

	progress := newHFDownloadProgress()
	staleTimedOut := make(chan struct{})
	progressHandlerInstalled := false
	downloadFinished := false

	if opts.StaleProgressTimeout > 0 || opts.ProgressLogInterval > 0 {
		if opts.ProgressCallbackThrottleTime <= 0 {
			opts.ProgressCallbackThrottleTime = 250 * time.Millisecond
		}
		progressHandlerInstalled = installProgressHandler(hubClient, progress, opts.ProgressCallbackThrottleTime, logger)
	}
	if progressHandlerInstalled {
		// Disable the handler only after the download goroutine has returned. On a timeout
		// that goroutine is still running and may be inside the callback, so the handler
		// stays until the process exits.
		defer func() {
			if !downloadFinished {
				return
			}
			if err := hubClient.DisableProgress(); err != nil {
				logger.Warnf("Unable to disable HuggingFace/Xet progress watchdog: %v", err)
			}
		}()
	}

	if progressHandlerInstalled && opts.StaleProgressTimeout > 0 {
		staleCtx, staleCancel := context.WithCancel(ctx)
		ctx = staleCtx
		defer staleCancel()
		go watchStaleProgress(staleCtx, staleCancel, opts.StaleProgressTimeout, progress.changed, staleTimedOut)
	}

	start := time.Now()
	logger.Infof("Starting HuggingFace/Xet snapshot download for repo %s revision %s with timeout %v and stale-progress timeout %v",
		req.RepoID, req.Revision, opts.DownloadTimeout, opts.StaleProgressTimeout)

	resultCh := make(chan hfSnapshotDownloadResult, 1)
	go func() {
		path, err := hubClient.DownloadSnapshotWithContext(ctx, req)
		resultCh <- hfSnapshotDownloadResult{path: path, err: err}
	}()

	// A nil channel never fires, so a zero interval logs no periodic progress.
	var logTick <-chan time.Time
	if opts.ProgressLogInterval > 0 {
		ticker := time.NewTicker(opts.ProgressLogInterval)
		defer ticker.Stop()
		logTick = ticker.C
	}
	progressLog := hfProgressLog{start: start, lastAt: start}
	for {
		select {
		case <-logTick:
			progressLog.logOnce(time.Now(), progress, logger)
		case result := <-resultCh:
			downloadFinished = true
			duration := time.Since(start)
			if result.err != nil {
				return "", downloadFailure(opts, isStaleProgressTimeout(staleTimedOut), ctx.Err() == context.DeadlineExceeded, duration, result.err)
			}
			logger.Infof("HuggingFace/Xet snapshot download completed in %v", duration)
			return result.path, nil
		case <-ctx.Done():
			return "", downloadFailure(opts, isStaleProgressTimeout(staleTimedOut), true, time.Since(start), nil)
		}
	}
}

// hfDownloadProgress holds what the hub client last reported about a download. The hub
// client writes it from its own threads while the download's caller reads it.
type hfDownloadProgress struct {
	mu         sync.Mutex
	last       hfDownloadProgressSnapshot
	totalBytes uint64
	// seen is true once any update arrived; advancedAt is when bytes or files last grew.
	seen       bool
	advancedAt time.Time
	// changed tells the stale-progress guard that an update differed from the one before it.
	changed chan struct{}
}

func newHFDownloadProgress() *hfDownloadProgress {
	return &hfDownloadProgress{changed: make(chan struct{}, 1)}
}

// record is the progress callback. A repeated update with the same counters is not progress.
func (p *hfDownloadProgress) record(update xet.ProgressUpdate) {
	current := hfDownloadProgressSnapshot{
		completedBytes:            update.CompletedBytes,
		completedFiles:            update.CompletedFiles,
		currentFileCompletedBytes: update.CurrentFileCompletedBytes,
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.seen = true
	p.totalBytes = update.TotalBytes
	if current.completedBytes > p.last.completedBytes || current.completedFiles > p.last.completedFiles {
		p.advancedAt = time.Now()
	}
	if current == p.last {
		return
	}
	p.last = current
	select {
	case p.changed <- struct{}{}:
	default:
	}
}

// installProgressHandler asks the hub client to report progress to progress.record. A hub
// client that cannot report progress still downloads; the caller then runs without the handler.
func installProgressHandler(hubClient HubClient, progress *hfDownloadProgress, throttle time.Duration, logger logging.Interface) bool {
	if err := hubClient.SetProgressHandler(progress.record, throttle); err != nil {
		logger.Warnf("Unable to install HuggingFace/Xet progress watchdog: %v", err)
		return false
	}
	return true
}

// watchStaleProgress cancels the download when its progress does not change for timeout. It
// closes timedOut first, so the caller can tell this cancel from the overall deadline.
func watchStaleProgress(ctx context.Context, cancel context.CancelFunc, timeout time.Duration, changed <-chan struct{}, timedOut chan<- struct{}) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-changed:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(timeout)
		case <-timer.C:
			close(timedOut)
			cancel()
			return
		}
	}
}

// hfProgressLog remembers the previous progress line, so the next one can report a rate.
type hfProgressLog struct {
	start     time.Time
	lastAt    time.Time
	lastBytes uint64
}

// logOnce writes one progress line. It runs on a timer, not on the progress callback, so a
// download that reports nothing still shows in the log.
func (l *hfProgressLog) logOnce(now time.Time, progress *hfDownloadProgress, logger logging.Interface) {
	progress.mu.Lock()
	snapshot, total, seen, advancedAt := progress.last, progress.totalBytes, progress.seen, progress.advancedAt
	progress.mu.Unlock()
	sinceLastLine, bytesAtLastLine := now.Sub(l.lastAt), l.lastBytes
	l.lastAt, l.lastBytes = now, snapshot.completedBytes
	if !seen {
		logger.Infof("HuggingFace/Xet download progress: unavailable (no progress updates received); elapsed=%s", now.Sub(l.start).Round(time.Second))
		return
	}
	totalLabel := "unavailable"
	if total > 0 {
		totalLabel = fmt.Sprint(total)
	}
	ageLabel := "unavailable"
	if !advancedAt.IsZero() {
		ageLabel = now.Sub(advancedAt).Round(time.Second).String()
	}
	var rate float64
	if snapshot.completedBytes >= bytesAtLastLine {
		rate = float64(snapshot.completedBytes-bytesAtLastLine) / sinceLastLine.Seconds()
	}
	logger.Infof("HuggingFace/Xet download progress: downloaded_bytes=%d total_bytes=%s rate_bytes_per_second=%.2f last_progress_age=%s completed_files=%d",
		snapshot.completedBytes, totalLabel, rate, ageLabel, snapshot.completedFiles)
}

// downloadFailure is the error of a download that did not complete. It names the guard that
// ended the download, and wraps the download's own error when the download returned one.
func downloadFailure(opts hfDownloadOptions, staleTimedOut, deadlineExceeded bool, duration time.Duration, cause error) error {
	var reason string
	switch {
	case staleTimedOut:
		reason = fmt.Sprintf("HuggingFace/Xet snapshot download made no bytes/files progress for %s after %s", opts.StaleProgressTimeout, duration)
	case deadlineExceeded:
		reason = fmt.Sprintf("HuggingFace/Xet snapshot download exceeded timeout %s after %s", opts.DownloadTimeout, duration)
	default:
		return cause
	}
	if cause == nil {
		return errors.New(reason)
	}
	return fmt.Errorf("%s: %w", reason, cause)
}

func isStaleProgressTimeout(staleTimedOut <-chan struct{}) bool {
	select {
	case <-staleTimedOut:
		return true
	default:
		return false
	}
}

func GetFileChecksum(filePath string, algorithm string) (string, error) {
	var h hash.Hash

	switch algorithm {
	case MD5ChecksumAlgorithm:
		h = md5.New()
	case SHA256ChecksumAlgorithm:
		h = sha256.New()
	default:
		return "", fmt.Errorf("unsupported checksum algorithm: %s", algorithm)
	}

	file, err := os.Open(filePath)
	if err != nil {
		return "", err
	}
	defer file.Close()

	if _, err := io.Copy(h, file); err != nil {
		return "", err
	}

	return base64.StdEncoding.EncodeToString(h.Sum(nil)), nil
}

func GetObjectMetadatWithFileChecksum(config *common.ChecksumConfig, filePath string, logger logging.Interface) map[string]string {
	var metadata map[string]string = nil
	if config != nil && config.UploadEnabled {
		checksum, err := GetFileChecksum(filePath, config.ChecksumAlgorithm)
		if err != nil {
			logger.Warnf("Failed to compute checksum for %s: %+v", filePath, err)
		}

		if config.ChecksumAlgorithm == MD5ChecksumAlgorithm {
			metadata = map[string]string{
				OCIObjectMD5MetadataKey: checksum,
			}
		} else if config.ChecksumAlgorithm == SHA256ChecksumAlgorithm {
			metadata = map[string]string{
				OCIObjectSHA256MetadataKey: checksum,
			}
		}
	}
	return metadata
}

func newChecksumLimiter(config *common.ChecksumConfig) chan struct{} {
	return make(chan struct{}, effectiveChecksumConcurrency(config))
}

func getObjectMetadataWithChecksumLimit(
	config *common.ChecksumConfig,
	filePath string,
	logger logging.Interface,
	limiter chan struct{},
) map[string]string {
	if config == nil || !config.UploadEnabled {
		return nil
	}

	limiter <- struct{}{}
	defer func() { <-limiter }()
	return getObjectMetadataWithChecksumFunc(config, filePath, logger)
}

func effectiveChecksumConcurrency(config *common.ChecksumConfig) int {
	if config == nil || config.Concurrency < 1 {
		return 1
	}
	return config.Concurrency
}
