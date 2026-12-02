package modelconfig

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"path"
	"path/filepath"
	"sort"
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

// SafetensorsFileInput provides a safetensors-related file from a non-filesystem source.
// Data for .safetensors files only needs to contain the 8-byte header length followed by
// the JSON header bytes; tensor payload bytes are not required for metadata parsing.
type SafetensorsFileInput struct {
	Path string
	Data []byte
}

// SafetensorsWeights summarizes the logical weights found across shard headers.
type SafetensorsWeights struct {
	ParameterCount int64
	excludedParams int64
	storedBytes    int64 // Excluded weights and quantization metadata.
}

// EstimateSizeBytes adds the stored bytes of excluded weights and quantization
// metadata to the estimated size of the quantized weights.
func (w SafetensorsWeights) EstimateSizeBytes(dtype string, quantConfig *HFQuantConfig) int64 {
	remainingBytes := EstimateModelSizeBytesWithQuantConfig(w.ParameterCount-w.excludedParams, dtype, quantConfig)
	if remainingBytes < 0 || remainingBytes > math.MaxInt64-w.storedBytes {
		return 0
	}
	return w.storedBytes + remainingBytes
}

type safetensorsCounter struct {
	quantConfig *HFQuantConfig
	weights     *SafetensorsWeights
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
	var weights SafetensorsWeights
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
	}

	files, err := os.ReadDir(dir)
	if err != nil {
		return 0, fmt.Errorf("list directory %s: %w", dir, err)
	}

	var totalParams int64
	safetensorsFound := false
	for _, f := range files {
		if !strings.HasSuffix(f.Name(), SafetensorsExt) {
			continue
		}
		fullPath := filepath.Join(dir, f.Name())
		params, err := c.countFile(fullPath)
		if err != nil {
			return 0, fmt.Errorf("parse safetensors file %s: %w", fullPath, err)
		}
		if totalParams > math.MaxInt64-params {
			return 0, fmt.Errorf("parameter count overflow when processing %s", fullPath)
		}
		totalParams += params
		safetensorsFound = true
	}
	if !safetensorsFound {
		return 0, fmt.Errorf("no .safetensors files found in directory %s", dir)
	}
	return totalParams, nil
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
	var weights SafetensorsWeights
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
		return parseSafetensorsIndexData(byPath[indexPath], indexPath, func(shard string) (int64, error) {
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

	var totalParams int64
	for _, safetensorsPath := range safetensorsPaths {
		params, err := c.countReader(bytes.NewReader(byPath[safetensorsPath]), safetensorsPath)
		if err != nil {
			return 0, fmt.Errorf("failed to parse safetensors file '%s': %w", safetensorsPath, err)
		}
		if totalParams > math.MaxInt64-params {
			return 0, fmt.Errorf("parameter count overflow when processing '%s': total would exceed maximum value", safetensorsPath)
		}
		totalParams += params
	}
	return totalParams, nil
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

	var raw map[string]struct {
		Shape       []int64         `json:"shape"`
		Dtype       string          `json:"dtype"`
		DataOffsets json.RawMessage `json:"data_offsets"`
	}

	if err := json.Unmarshal(headerBytes, &raw); err != nil {
		return 0, fmt.Errorf("failed to parse JSON header from '%s': %w", label, err)
	}

	var total int64 = 0
	for tensorName, tensor := range raw {
		if tensorName == "__metadata__" {
			continue
		}
		// Validate the storage shape before applying any packing factor.
		if tensor.Shape == nil {
			continue
		}
		var dimProduct int64 = 1
		for i, dim := range tensor.Shape {
			if dim <= 0 {
				return 0, fmt.Errorf("tensor '%s' in '%s' has invalid dimension %d at index %d",
					tensorName, label, dim, i)
			}
			if dimProduct > 0 && dim > math.MaxInt64/dimProduct {
				return 0, fmt.Errorf("dimension overflow for tensor '%s' in '%s': multiplication would exceed maximum value",
					tensorName, label)
			}
			dimProduct *= dim
		}

		count, useStoredSize := classifyTensorParams(tensorName, dimProduct, tensor.Dtype, c.quantConfig)
		if len(tensor.Shape) == 0 {
			// Keep the existing logical count for scalars. A scalar scale still stores one element.
			count = 0
		}
		if total > math.MaxInt64-count {
			return 0, fmt.Errorf("parameter count overflow in '%s': total would exceed maximum value", label)
		}
		total += count
		if c.weights == nil || !useStoredSize {
			continue
		}
		size, ok := tensorStorageBytes(dimProduct, tensor.Dtype, tensor.DataOffsets)
		if !ok || c.weights.storedBytes > math.MaxInt64-size {
			return 0, fmt.Errorf("stored tensor size overflow for %q in %s", tensorName, label)
		}
		c.weights.storedBytes += size
		c.weights.excludedParams += count
	}

	return total, nil
}

// A known storage dtype and shape determine the payload size even if the
// offsets are missing or inconsistent. For newer dtypes use the recorded span.
func tensorStorageBytes(elements int64, dtype string, rawOffsets json.RawMessage) (int64, bool) {
	var bytesPerElement int64
	switch strings.ToUpper(dtype) {
	case "F4":
		return elements/2 + elements%2, true
	case "F6_E2M3", "F6_E3M2":
		// Four 6-bit elements occupy three bytes. Round up a partial group.
		return elements/4*3 + (elements%4*6+7)/8, true
	case "BOOL", "U8", "I8", "F8_E4M3", "F8_E5M2", "F8_E8M0", "F8_E4M3FNUZ", "F8_E5M2FNUZ":
		bytesPerElement = 1
	case "BF16", "F16", "I16", "U16":
		bytesPerElement = 2
	case "F32", "I32", "U32":
		bytesPerElement = 4
	case "F64", "C64", "I64", "U64":
		bytesPerElement = 8
	default:
		var offsets []int64
		if json.Unmarshal(rawOffsets, &offsets) == nil && len(offsets) == 2 && offsets[0] >= 0 && offsets[1] > offsets[0] {
			return offsets[1] - offsets[0], true
		}
		size := EstimateModelSizeBytes(elements, dtype)
		return size, size >= 0
	}
	if elements > math.MaxInt64/bytesPerElement {
		return 0, false
	}
	return elements * bytesPerElement, true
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
	return parseSafetensorsIndexData(data, indexPath, func(shard string) (int64, error) {
		shardPath := filepath.Join(dir, shard)
		return c.countFile(shardPath)
	})
}

func parseSafetensorsIndexData(data []byte, indexPath string, parseShard func(string) (int64, error)) (int64, error) {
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
	shardSet := make(map[string]struct{})
	for _, shard := range index.WeightMap {
		if shard == "" {
			return 0, fmt.Errorf("empty shard filename found in index %s", indexPath)
		}
		shardSet[shard] = struct{}{}
	}
	shards := make([]string, 0, len(shardSet))
	for shard := range shardSet {
		shards = append(shards, shard)
	}
	sort.Strings(shards)

	var total int64
	for _, shard := range shards {
		count, err := parseShard(shard)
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
