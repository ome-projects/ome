package modelconfig

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

const (
	maxSafetensorsHeaderSize = 10 * 1024 * 1024

	// SafetensorsExt is the file extension of a safetensors shard.
	SafetensorsExt = ".safetensors"
	// SafetensorsIndexFileName is the manifest sharded safetensors
	// models ship listing tensor_name → shard_filename.
	SafetensorsIndexFileName = "model.safetensors.index.json"
)

var errNoSafetensors = errors.New("no .safetensors files found")

// SafetensorsFileInput provides a safetensors-related file from a non-filesystem source.
// Data for .safetensors files only needs to contain the 8-byte header length followed by
// the JSON header bytes; tensor payload bytes are not required for metadata parsing.
type SafetensorsFileInput struct {
	Path string
	Data []byte
}

// SafetensorsWeights keeps logical parameters separate from their serialized size.
type SafetensorsWeights struct {
	ParameterCount  int64
	payloadBytes    int64
	completeOffsets bool
}

// EstimateSizeBytes uses the tensor payload when every shard has valid offsets.
// Without offsets, the config supplies the precision of the logical parameters.
func (w SafetensorsWeights) EstimateSizeBytes(dtype string, quantConfig *HFQuantConfig) int64 {
	if w.completeOffsets {
		return w.payloadBytes
	}
	return EstimateModelSizeBytesWithQuantConfig(w.ParameterCount, dtype, quantConfig)
}

func (w *SafetensorsWeights) add(other SafetensorsWeights) error {
	if other.ParameterCount > math.MaxInt64-w.ParameterCount || other.payloadBytes > math.MaxInt64-w.payloadBytes {
		return fmt.Errorf("safetensors weight total overflows int64")
	}
	w.ParameterCount += other.ParameterCount
	w.payloadBytes += other.payloadBytes
	w.completeOffsets = w.completeOffsets && other.completeOffsets
	return nil
}

type safetensorsCounter struct {
	quantConfig    *HFQuantConfig
	weights        *SafetensorsWeights
	indexedTensors []string
}

// FindAndParseSafetensors looks for a safetensors file in the same directory as the config file
// and parses it to count the total number of parameters. Naive count — see
// FindAndParseSafetensorsWithQuantConfig for the packed-quant-aware variant.
func FindAndParseSafetensors(configPath string) (int64, error) {
	return FindAndParseSafetensorsWithQuantConfig(configPath, nil)
}

// FindAndParseSafetensorsWithQuantConfig is the quant-aware variant.
// Non-nil quantConfig enables per-tensor classification (packed-quant
// storage multiplier + scale-tensor skip + exclude_modules); nil
// preserves the legacy naive-count behavior. Prefers a sibling
// model.safetensors.index.json over scanning *.safetensors files
// because the index gives us deterministic shard ordering.
func FindAndParseSafetensorsWithQuantConfig(configPath string, quantConfig *HFQuantConfig) (int64, error) {
	return safetensorsCounter{quantConfig: quantConfig}.countDirectory(configPath)
}

// ReadSafetensorsWeights reads the parameter count and weight sizes in one header scan.
func ReadSafetensorsWeights(configPath string, quantConfig *HFQuantConfig) (SafetensorsWeights, error) {
	weights := SafetensorsWeights{completeOffsets: true}
	counter := safetensorsCounter{quantConfig: quantConfig, weights: &weights}
	count, err := counter.countDirectory(configPath)
	if err != nil {
		return SafetensorsWeights{}, err
	}
	weights.ParameterCount = count
	return weights, nil
}

func (c safetensorsCounter) countDirectory(configPath string) (int64, error) {
	if configPath == "" {
		return 0, fmt.Errorf("config path cannot be empty")
	}

	dir := filepath.Dir(configPath)

	indexPath := filepath.Join(dir, SafetensorsIndexFileName)
	if _, err := os.Stat(indexPath); err == nil {
		count, err := c.countIndexFile(indexPath)
		if err != nil {
			return 0, fmt.Errorf("parse safetensors index %s: %w", indexPath, err)
		}
		return count, nil
	} else if !os.IsNotExist(err) {
		return 0, err
	}

	files, err := os.ReadDir(dir)
	if err != nil {
		return 0, fmt.Errorf("list directory %s: %w", dir, err)
	}

	var shards []string
	for _, f := range files {
		if strings.HasSuffix(f.Name(), SafetensorsExt) {
			shards = append(shards, filepath.Join(dir, f.Name()))
		}
	}
	if len(shards) == 0 {
		return 0, fmt.Errorf("%w in directory %s", errNoSafetensors, dir)
	}
	return countUnindexedShards(shards, c.countFile)
}

// FindAndParseSafetensorsFiles parses safetensors metadata from an explicit set of files.
// It supports either model.safetensors.index.json plus referenced shard headers, or
// all .safetensors files in the set when no index is present. Naive count — see
// FindAndParseSafetensorsFilesWithQuantConfig for the packed-quant-aware variant.
func FindAndParseSafetensorsFiles(files []SafetensorsFileInput) (int64, error) {
	return FindAndParseSafetensorsFilesWithQuantConfig(files, nil)
}

// FindAndParseSafetensorsFilesWithQuantConfig is the quant-aware
// variant. See FindAndParseSafetensorsWithQuantConfig.
func FindAndParseSafetensorsFilesWithQuantConfig(files []SafetensorsFileInput, quantConfig *HFQuantConfig) (int64, error) {
	return safetensorsCounter{quantConfig: quantConfig}.countFiles(files)
}

// ReadSafetensorsWeightsFromFiles is the in-memory counterpart of ReadSafetensorsWeights.
func ReadSafetensorsWeightsFromFiles(files []SafetensorsFileInput, quantConfig *HFQuantConfig) (SafetensorsWeights, error) {
	weights := SafetensorsWeights{completeOffsets: true}
	counter := safetensorsCounter{quantConfig: quantConfig, weights: &weights}
	count, err := counter.countFiles(files)
	if err != nil {
		return SafetensorsWeights{}, err
	}
	weights.ParameterCount = count
	return weights, nil
}

func (c safetensorsCounter) countFiles(files []SafetensorsFileInput) (int64, error) {
	if len(files) == 0 {
		return 0, fmt.Errorf("safetensors file input set is empty")
	}

	byPath := make(map[string][]byte, len(files))
	var indexPaths []string
	var safetensorsPaths []string
	for _, file := range files {
		filePath := cleanSafetensorsInputPath(file.Path)
		if filePath == "" {
			continue
		}
		if _, exists := byPath[filePath]; exists {
			return 0, fmt.Errorf("duplicate safetensors input path %q", filePath)
		}
		byPath[filePath] = file.Data
		switch path.Base(filePath) {
		case SafetensorsIndexFileName:
			indexPaths = append(indexPaths, filePath)
		default:
			if strings.HasSuffix(path.Base(filePath), SafetensorsExt) {
				safetensorsPaths = append(safetensorsPaths, filePath)
			}
		}
	}

	sort.Strings(indexPaths)
	if len(indexPaths) > 0 {
		indexPath := indexPaths[0]
		indexDir := path.Dir(indexPath)
		return parseSafetensorsIndexData(byPath[indexPath], indexPath, func(shard string, tensors []string) (int64, error) {
			if c.weights != nil {
				c.indexedTensors = tensors
			}
			shardPath := cleanSafetensorsInputPath(shard)
			if shardPath == "" {
				return 0, fmt.Errorf("empty shard filename found in index '%s'", indexPath)
			}
			if indexDir != "." {
				shardPath = path.Join(indexDir, shardPath)
			}
			data, ok := byPath[shardPath]
			if !ok {
				return 0, fmt.Errorf("shard '%s' referenced in index '%s' was not provided", shardPath, indexPath)
			}
			return c.countReader(bytes.NewReader(data), shardPath)
		})
	}

	sort.Strings(safetensorsPaths)
	if len(safetensorsPaths) == 0 {
		return 0, fmt.Errorf("no .safetensors files found in input set")
	}

	return countUnindexedShards(safetensorsPaths, func(shard string) (int64, error) {
		return c.countReader(bytes.NewReader(byPath[shard]), shard)
	})
}

// Numbered shard names declare the set size even when the index was not supplied.
var numberedShard = regexp.MustCompile(`^(.*)-(\d+)-of-(\d+)\.safetensors$`)

func countUnindexedShards(shards []string, parseShard func(string) (int64, error)) (int64, error) {
	type series struct {
		expected int
		seen     map[int]bool
	}
	groups := make(map[string]series)
	var total int64
	for _, shard := range shards {
		if parts := numberedShard.FindStringSubmatch(shard); parts != nil {
			number, errN := strconv.Atoi(parts[2])
			expected, errTotal := strconv.Atoi(parts[3])
			group, exists := groups[parts[1]]
			if !exists {
				group = series{expected: expected, seen: make(map[int]bool)}
				groups[parts[1]] = group
			}
			if errN != nil || errTotal != nil || expected < 1 || number > expected || group.expected != expected || group.seen[number] {
				return 0, fmt.Errorf("inconsistent shard number in %q", shard)
			}
			group.seen[number] = true
		}
		count, err := parseShard(shard)
		if err != nil {
			return 0, fmt.Errorf("failed to parse safetensors file '%s': %w", shard, err)
		}
		if count > math.MaxInt64-total {
			return 0, fmt.Errorf("parameter count overflow processing %q", shard)
		}
		total += count
	}
	for prefix, group := range groups {
		seen := len(group.seen)
		if group.seen[0] {
			seen--
		} // Zero-based exporters put the last index in the suffix.
		if seen != group.expected {
			return 0, fmt.Errorf("incomplete shard set %q: found %d of %d", prefix, len(group.seen), group.expected)
		}
	}
	return total, nil
}

// ParseSafetensors parses a single safetensors file (naive count).
func ParseSafetensors(path string) (int64, error) {
	return safetensorsCounter{}.countFile(path)
}

func (c safetensorsCounter) countFile(path string) (int64, error) {
	if path == "" {
		return 0, fmt.Errorf("safetensors file path cannot be empty")
	}

	file, err := os.Open(path)
	if err != nil {
		return 0, fmt.Errorf("failed to open safetensors file '%s': %w", path, err)
	}
	defer file.Close()

	return c.countReader(file, path)
}

// ParseSafetensorsBytes parses metadata from bytes containing the
// 8-byte header length followed by the JSON header (naive count).
func ParseSafetensorsBytes(data []byte, label string) (int64, error) {
	return ParseSafetensorsBytesWithQuantConfig(data, label, nil)
}

// ParseSafetensorsBytesWithQuantConfig is the quant-aware variant.
func ParseSafetensorsBytesWithQuantConfig(data []byte, label string, quantConfig *HFQuantConfig) (int64, error) {
	return safetensorsCounter{quantConfig: quantConfig}.countReader(bytes.NewReader(data), label)
}

// ParseSafetensorsReader parses metadata from a reader (naive count).
func ParseSafetensorsReader(reader io.Reader, label string) (int64, error) {
	return safetensorsCounter{}.countReader(reader, label)
}

func (c safetensorsCounter) countReader(reader io.Reader, label string) (int64, error) {
	if label == "" {
		label = "safetensors input"
	}

	headerLenBuf := make([]byte, 8)
	if _, err := io.ReadFull(reader, headerLenBuf); err != nil {
		return 0, fmt.Errorf("read header length from %s: %w", label, err)
	}
	headerLen := binary.LittleEndian.Uint64(headerLenBuf)

	// Defensive cap — a corrupted file can claim an absurd header
	// length and exhaust memory if we blindly allocate.
	if headerLen > maxSafetensorsHeaderSize {
		return 0, fmt.Errorf("header length %d in %s exceeds maximum %d bytes",
			headerLen, label, maxSafetensorsHeaderSize)
	}

	headerBytes := make([]byte, headerLen)
	if _, err := io.ReadFull(reader, headerBytes); err != nil {
		return 0, fmt.Errorf("read JSON header from %s: %w", label, err)
	}
	return c.countHeader(headerBytes, label)
}

// ParseSafetensorsHeader counts parameters naively (sum of shape
// products). Backward-compat shim — new callers with a quant config
// should use ParseSafetensorsHeaderQuantAware for accurate counts on
// packed-quant formats.
func ParseSafetensorsHeader(headerBytes []byte, label string) (int64, error) {
	return ParseSafetensorsHeaderQuantAware(headerBytes, label, nil)
}

// ParseSafetensorsHeaderQuantAware counts logical parameters per tensor.
// Nil quantConfig matches the legacy naive sum.
func ParseSafetensorsHeaderQuantAware(headerBytes []byte, label string, quantConfig *HFQuantConfig) (int64, error) {
	return safetensorsCounter{quantConfig: quantConfig}.countHeader(headerBytes, label)
}

func (c safetensorsCounter) countHeader(headerBytes []byte, label string) (int64, error) {
	if label == "" {
		label = "safetensors input"
	}

	var raw map[string]json.RawMessage
	if err := json.Unmarshal(headerBytes, &raw); err != nil {
		return 0, fmt.Errorf("failed to parse JSON header from '%s': %w", label, err)
	}
	delete(raw, "__metadata__") // User metadata is an arbitrary string map, not a tensor.
	for _, name := range c.indexedTensors {
		if _, ok := raw[name]; !ok {
			return 0, fmt.Errorf("indexed tensor %q missing from %s", name, label)
		}
	}
	var spans [][2]int64
	if c.weights != nil && c.weights.completeOffsets {
		if len(raw) == 0 {
			return 0, fmt.Errorf("no tensors in %s", label)
		}
		spans = make([][2]int64, 0, len(raw))
	}
	var total int64
	for tensorName, entry := range raw {
		var tensor struct {
			Shape       []int64         `json:"shape"`
			Dtype       string          `json:"dtype"`
			DataOffsets json.RawMessage `json:"data_offsets"`
		}
		if err := json.Unmarshal(entry, &tensor); err != nil {
			return 0, fmt.Errorf("parse tensor %q in %s: %w", tensorName, label, err)
		}
		// Validate the storage shape before applying any packing factor.
		if tensor.Shape == nil {
			if c.weights != nil {
				return 0, fmt.Errorf("missing shape for %q in %s", tensorName, label)
			}
			continue
		}
		var dimProduct int64 = 1
		for i, dim := range tensor.Shape {
			if dim < 0 {
				return 0, fmt.Errorf("tensor '%s' in '%s' has invalid dimension %d at index %d",
					tensorName, label, dim, i)
			}
			if dimProduct > 0 && dim > math.MaxInt64/dimProduct {
				return 0, fmt.Errorf("dimension overflow for tensor '%s' in '%s': multiplication would exceed maximum value",
					tensorName, label)
			}
			dimProduct *= dim
		}

		count := classifyTensorParams(tensorName, dimProduct, tensor.Dtype, c.quantConfig)
		if len(tensor.Shape) == 0 {
			// Keep the existing logical count for scalars. A scalar scale still stores one element.
			count = 0
		}
		if total > math.MaxInt64-count {
			return 0, fmt.Errorf("parameter count overflow in '%s': total would exceed maximum value", label)
		}
		total += count
		if c.weights != nil && c.weights.completeOffsets {
			var offsets []int64
			if json.Unmarshal(tensor.DataOffsets, &offsets) != nil || len(offsets) != 2 ||
				bytes.Contains(tensor.DataOffsets, []byte("null")) || offsets[0] < 0 || offsets[1] < offsets[0] ||
				!matchesStorageSize(tensor.Dtype, dimProduct, offsets[1]-offsets[0]) {
				c.weights.completeOffsets = false
			} else {
				spans = append(spans, [2]int64{offsets[0], offsets[1]})
			}
		}
	}

	if c.weights != nil && c.weights.completeOffsets {
		c.weights.addShardPayload(spans)
	}
	return total, nil
}

// Compare the serialized shape, before quantization packing changes the logical count.
func matchesStorageSize(dtype string, elements, span int64) bool {
	var bits int64
	switch dtype {
	case "F4":
		bits = 4
	case "F6_E2M3", "F6_E3M2":
		bits = 6
	case "BOOL", "U8", "I8", "F8_E4M3", "F8_E5M2", "F8_E8M0", "F8_E4M3FNUZ", "F8_E5M2FNUZ":
		bits = 8
	case "BF16", "F16", "U16", "I16":
		bits = 16
	case "F32", "U32", "I32":
		bits = 32
	case "F64", "U64", "I64", "C64":
		bits = 64
	default:
		return true // Unrecognized storage types still use structurally valid offsets.
	}
	if elements > math.MaxInt64/bits {
		return false
	}
	sizeBits := elements * bits
	return sizeBits%8 == 0 && span == sizeBits/8
}

// Offsets are relative to one shard. Only adjacent, non-overlapping ranges
// cover its payload. Their lengths sum to the end of the last range.
func (w *SafetensorsWeights) addShardPayload(spans [][2]int64) {
	sort.Slice(spans, func(i, j int) bool {
		if spans[i][0] == spans[j][0] {
			return spans[i][1] < spans[j][1]
		}
		return spans[i][0] < spans[j][0]
	})
	var end int64
	for _, span := range spans {
		if span[0] != end {
			w.completeOffsets = false
			return
		}
		end = span[1]
	}
	if end > math.MaxInt64-w.payloadBytes {
		w.completeOffsets = false
		return
	}
	w.payloadBytes += end
}

// ParseSafetensorsIndex parses model.safetensors.index.json for
// sharded models (naive count).
func ParseSafetensorsIndex(indexPath string) (int64, error) {
	return safetensorsCounter{}.countIndexFile(indexPath)
}

func (c safetensorsCounter) countIndexFile(indexPath string) (int64, error) {
	if indexPath == "" {
		return 0, fmt.Errorf("index path cannot be empty")
	}

	data, err := os.ReadFile(indexPath)
	if err != nil {
		return 0, fmt.Errorf("failed to read safetensors index file '%s': %w", indexPath, err)
	}

	dir := filepath.Dir(indexPath)
	return parseSafetensorsIndexData(data, indexPath, func(shard string, tensors []string) (int64, error) {
		if c.weights != nil {
			c.indexedTensors = tensors
		}
		shardPath := filepath.Join(dir, shard)
		return c.countFile(shardPath)
	})
}

func parseSafetensorsIndexData(data []byte, indexPath string, parseShard func(string, []string) (int64, error)) (int64, error) {
	var index struct {
		WeightMap map[string]string `json:"weight_map"`
	}
	if err := json.Unmarshal(data, &index); err != nil {
		return 0, fmt.Errorf("parse safetensors index JSON from %s: %w", indexPath, err)
	}
	if len(index.WeightMap) == 0 {
		return 0, fmt.Errorf("no weight mappings found in safetensors index %s", indexPath)
	}

	// Dedupe shard filenames; the index maps every tensor name to a
	// shard, so the same shard appears many times.
	shardSet := make(map[string][]string)
	for name, shard := range index.WeightMap {
		if shard == "" {
			return 0, fmt.Errorf("empty shard filename found in index %s", indexPath)
		}
		shardSet[shard] = append(shardSet[shard], name)
	}
	shards := make([]string, 0, len(shardSet))
	for shard := range shardSet {
		shards = append(shards, shard)
	}
	sort.Strings(shards)

	// The index is authoritative. Some exporters number shards from zero and
	// put the last index, rather than the shard count, in the filename.
	var total int64
	for _, shard := range shards {
		count, err := parseShard(shard, shardSet[shard])
		if err != nil {
			return 0, fmt.Errorf("parse shard %s referenced in index %s: %w", shard, indexPath, err)
		}
		if total > math.MaxInt64-count {
			return 0, fmt.Errorf("parameter count overflow processing shards from %s", indexPath)
		}
		total += count
	}
	return total, nil
}

func cleanSafetensorsInputPath(filePath string) string {
	filePath = strings.TrimSpace(filePath)
	if filePath == "" {
		return ""
	}
	filePath = strings.TrimLeft(filepath.ToSlash(filePath), "/")
	return path.Clean(filePath)
}
