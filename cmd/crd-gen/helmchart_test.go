package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"sigs.k8s.io/yaml"

	"sigs.k8s.io/ome/pkg/digest"
)

var (
	defineBlock = regexp.MustCompile(`(?s)\{\{- define "([^"]+)" -\}\}\n(.*?)\{\{- end \}\}\n`)
	includeLine = regexp.MustCompile(`(?m)^([ ]*)\{\{- include "([^"]+)" \. \| nindent (\d+) \}\}$`)
)

func resourcesSchema() map[string]interface{} {
	return map[string]interface{}{
		"type": "object",
		"properties": map[string]interface{}{
			"limits":   map[string]interface{}{"type": "object", "additionalProperties": map[string]interface{}{"type": "string"}},
			"requests": map[string]interface{}{"type": "object", "additionalProperties": map[string]interface{}{"type": "string"}},
		},
	}
}

func containerSchema() map[string]interface{} {
	return map[string]interface{}{
		"type":     "object",
		"required": []interface{}{"name"},
		"properties": map[string]interface{}{
			"name":      map[string]interface{}{"type": "string"},
			"image":     map[string]interface{}{"type": "string"},
			"resources": resourcesSchema(),
			"ports": map[string]interface{}{
				"type": "array",
				"items": map[string]interface{}{
					"type": "object",
					"properties": map[string]interface{}{
						"containerPort": map[string]interface{}{"type": "integer", "format": "int32", "maximum": json.Number("65535")},
						"protocol":      map[string]interface{}{"type": "string", "default": "TCP"},
					},
				},
			},
		},
	}
}

func podSchema() map[string]interface{} {
	return map[string]interface{}{
		"type": "object",
		"properties": map[string]interface{}{
			"containers":     map[string]interface{}{"type": "array", "items": containerSchema()},
			"initContainers": map[string]interface{}{"type": "array", "items": containerSchema()},
			"resources":      resourcesSchema(),
		},
	}
}

func crdDoc(name string, spec map[string]interface{}) map[string]interface{} {
	return map[string]interface{}{
		"apiVersion": "apiextensions.k8s.io/v1",
		"kind":       "CustomResourceDefinition",
		"metadata":   map[string]interface{}{"name": name + "s.example.com"},
		"spec": map[string]interface{}{
			"group": "example.com",
			"names": map[string]interface{}{"kind": name, "plural": name + "s"},
			"scope": "Namespaced",
			"versions": []interface{}{
				map[string]interface{}{
					"name":    "v1",
					"served":  true,
					"storage": true,
					"schema": map[string]interface{}{
						"openAPIV3Schema": map[string]interface{}{
							"type": "object",
							"properties": map[string]interface{}{
								"spec": spec,
							},
						},
					},
				},
			},
		},
	}
}

func writeDoc(t *testing.T, dir, name string, doc map[string]interface{}) string {
	t.Helper()
	data, err := yaml.Marshal(doc)
	require.NoError(t, err)
	path := filepath.Join(dir, name)
	require.NoError(t, os.WriteFile(path, data, 0o600))
	return path
}

func parseDoc(t *testing.T, data []byte) map[string]interface{} {
	t.Helper()
	doc := map[string]interface{}{}
	require.NoError(t, yaml.Unmarshal(data, &doc, useNumber))
	return doc
}

func parsePartials(data []byte) map[string]string {
	out := map[string]string{}
	for _, m := range defineBlock.FindAllSubmatch(data, -1) {
		out[string(m[1])] = string(m[2])
	}
	return out
}

// expandIncludes resolves include lines the way Helm's include + nindent do:
// the include line is replaced by the partial body, every body line indented
// by the line's own indentation plus the nindent width.
func expandIncludes(t *testing.T, doc string, partials map[string]string) string {
	t.Helper()
	for i := 0; i < 10000; i++ {
		m := includeLine.FindStringSubmatchIndex(doc)
		if m == nil {
			return doc
		}
		lead := doc[m[2]:m[3]]
		name := doc[m[4]:m[5]]
		n, err := strconv.Atoi(doc[m[6]:m[7]])
		require.NoError(t, err)
		body, ok := partials[name]
		require.True(t, ok, "missing partial %s", name)
		pad := strings.Repeat(" ", len(lead)+n)
		indented := pad + strings.ReplaceAll(strings.TrimSuffix(body, "\n"), "\n", "\n"+pad)
		doc = doc[:m[0]] + indented + doc[m[1]:]
	}
	t.Fatal("include expansion did not terminate")
	return ""
}

func fixtureInputs(t *testing.T) []string {
	t.Helper()
	dir := t.TempDir()
	a := crdDoc("Alpha", map[string]interface{}{
		"type": "object",
		"properties": map[string]interface{}{
			"engine":  podSchema(),
			"decoder": podSchema(),
			"name":    map[string]interface{}{"type": "string"},
		},
	})
	b := crdDoc("Beta", map[string]interface{}{
		"type": "object",
		"properties": map[string]interface{}{
			"template": podSchema(),
		},
	})
	return []string{writeDoc(t, dir, "a.yaml", a), writeDoc(t, dir, "b.yaml", b)}
}

var testOpts = helmChartOptions{MinBytes: 100, PartialsFile: "_schemas.tpl", Prefix: "test.schema"}

func mustRead(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	return data
}

func TestBuildHelmChartRoundTrip(t *testing.T) {
	inputs := fixtureInputs(t)
	files, err := buildHelmChart(inputs, testOpts)
	require.NoError(t, err)
	partials := parsePartials(files["_schemas.tpl"])
	for _, in := range inputs {
		want := parseDoc(t, mustRead(t, in))
		tpl, ok := files[filepath.Base(in)]
		require.True(t, ok, "no template for %s", in)
		got := parseDoc(t, []byte(expandIncludes(t, string(tpl), partials)))
		assert.True(t, reflect.DeepEqual(want, got), "expanded %s differs from input", in)
	}
}

func TestBuildHelmChartSharesPartialsAcrossFiles(t *testing.T) {
	inputs := fixtureInputs(t)
	files, err := buildHelmChart(inputs, testOpts)
	require.NoError(t, err)
	partials := parsePartials(files["_schemas.tpl"])
	// The pod, container and resources schemas repeat across both files and
	// must be shared partials named by their content.
	for _, schema := range []map[string]interface{}{podSchema(), containerSchema(), resourcesSchema()} {
		assert.Contains(t, partials, "test.schema."+digest.Short([]byte(canonical(schema)), partialHashLength))
	}
	for name := range partials {
		assert.True(t, strings.HasPrefix(name, "test.schema."), name)
	}
	// A "properties" map is never a partial of its own: no define body is
	// only a "properties:" include wrapper.
	for name, body := range partials {
		assert.NotRegexp(t, `^properties:\n\{\{- include`, body, name)
	}
	assert.Equal(t, 2, len(includeLine.FindAll(files["a.yaml"], -1)), "engine and decoder become includes")
	assert.Equal(t, 1, len(includeLine.FindAll(files["b.yaml"], -1)), "template becomes an include")
	assert.NotContains(t, string(files["a.yaml"]), includeMarker)
	assert.NotContains(t, string(files["_schemas.tpl"]), includeMarker)
}

func TestBuildHelmChartDeterministic(t *testing.T) {
	inputs := fixtureInputs(t)
	first, err := buildHelmChart(inputs, testOpts)
	require.NoError(t, err)
	second, err := buildHelmChart(inputs, testOpts)
	require.NoError(t, err)
	require.Equal(t, len(first), len(second))
	for name, data := range first {
		assert.True(t, bytes.Equal(data, second[name]), "%s differs between runs", name)
	}
}

func TestBuildHelmChartNoRepeatsKeepsSchemaInline(t *testing.T) {
	inputs := fixtureInputs(t)
	opts := testOpts
	opts.MinBytes = 1 << 20
	files, err := buildHelmChart(inputs, opts)
	require.NoError(t, err)
	assert.Empty(t, parsePartials(files["_schemas.tpl"]))
	for _, in := range inputs {
		assert.Empty(t, includeLine.FindAll(files[filepath.Base(in)], -1))
		assert.True(t, reflect.DeepEqual(parseDoc(t, mustRead(t, in)), parseDoc(t, files[filepath.Base(in)])))
	}
}

// paddedSchema is an object whose canonical size grows one byte per padding
// letter, so tests can sit exactly on the size boundary.
func paddedSchema(padLen int) map[string]interface{} {
	return map[string]interface{}{
		"type": "object",
		"properties": map[string]interface{}{
			"note": map[string]interface{}{"type": "string", "description": strings.Repeat("a", padLen)},
		},
	}
}

func partialName(prefix string, schema map[string]interface{}) string {
	return prefix + "." + digest.Short([]byte(canonical(schema)), partialHashLength)
}

func TestBuildHelmChartRepeatedSchemaRules(t *testing.T) {
	rows := []struct {
		name string
		run  func(*testing.T)
	}{
		{"schema seen twice becomes a shared partial", ruleSchemaSeenTwiceBecomesASharedPartial},
		{"schema seen once stays inline", ruleSchemaSeenOnceStaysInline},
		{"schema at exactly min bytes counts", ruleSchemaAtExactlyMinBytesCounts},
		{"schema one byte under min bytes stays inline", ruleSchemaOneByteUnderMinBytesStaysInline},
		{"a properties map never becomes a partial", ruleAPropertiesMapNeverBecomesAPartial},
		{"a schema inside a list never becomes a partial", ruleASchemaInsideAListNeverBecomesAPartial},
		{"a nested schema under items stays eligible", ruleANestedSchemaUnderItemsStaysEligible},
		{"an identical schema in two files becomes one top partial", ruleAnIdenticalSchemaInTwoFilesBecomesOneTopPartial},
		{"a repeated schema stays inline inside a list", ruleARepeatedSchemaStaysInlineInsideAList},
		{"define blocks run in name order", ruleDefineBlocksRunInNameOrder},
		{"a partial body includes the partials it holds", ruleAPartialBodyIncludesThePartialsItHolds},
		{"input order changes no output byte", ruleInputOrderChangesNoOutputByte},
		{"the partials file keeps its header with no partials", ruleThePartialsFileKeepsItsHeaderWithNoPartials},
		{"every define body holds an object", ruleEveryDefineBodyHoldsAnObject},
	}
	for _, row := range rows {
		t.Run(row.name, row.run)
	}
}

func ruleSchemaSeenTwiceBecomesASharedPartial(t *testing.T) {
	dir := t.TempDir()
	a := crdDoc("TwiceA", map[string]interface{}{"type": "object", "properties": map[string]interface{}{
		"engine": podSchema(),
		"tagA":   map[string]interface{}{"type": "string"},
	}})
	b := crdDoc("TwiceB", map[string]interface{}{"type": "object", "properties": map[string]interface{}{
		"engine": podSchema(),
		"tagB":   map[string]interface{}{"type": "string"},
	}})
	inputs := []string{writeDoc(t, dir, "a.yaml", a), writeDoc(t, dir, "b.yaml", b)}
	files, err := buildHelmChart(inputs, testOpts)
	require.NoError(t, err)
	partials := parsePartials(files["_schemas.tpl"])
	assert.Contains(t, partials, partialName("test.schema", podSchema()))
	assert.Equal(t, 1, len(includeLine.FindAll(files["a.yaml"], -1)))
	assert.Equal(t, 1, len(includeLine.FindAll(files["b.yaml"], -1)))
}

func ruleSchemaSeenOnceStaysInline(t *testing.T) {
	dir := t.TempDir()
	a := crdDoc("OnceA", map[string]interface{}{"type": "object", "properties": map[string]interface{}{
		"engine": podSchema(),
		"tagA":   map[string]interface{}{"type": "string"},
	}})
	inputs := []string{writeDoc(t, dir, "a.yaml", a)}
	files, err := buildHelmChart(inputs, testOpts)
	require.NoError(t, err)
	partials := parsePartials(files["_schemas.tpl"])
	assert.NotContains(t, partials, partialName("test.schema", podSchema()))
	// The container schema occurs twice inside the one file, so it is shared.
	assert.Contains(t, partials, partialName("test.schema", containerSchema()))
	got := parseDoc(t, []byte(expandIncludes(t, string(files["a.yaml"]), partials)))
	assert.True(t, reflect.DeepEqual(parseDoc(t, mustRead(t, inputs[0])), got))
}

func ruleSchemaAtExactlyMinBytesCounts(t *testing.T) {
	pad := testOpts.MinBytes - len(canonical(paddedSchema(0)))
	require.GreaterOrEqual(t, pad, 1)
	block := paddedSchema(pad)
	require.Equal(t, testOpts.MinBytes, len(canonical(block)))
	dir := t.TempDir()
	mkdoc := func(name, tag string) map[string]interface{} {
		return crdDoc(name, map[string]interface{}{"type": "object", "properties": map[string]interface{}{
			"block": block,
			tag:     map[string]interface{}{"type": "string"},
		}})
	}
	inputs := []string{
		writeDoc(t, dir, "a.yaml", mkdoc("ExactA", "tagA")),
		writeDoc(t, dir, "b.yaml", mkdoc("ExactB", "tagB")),
	}
	files, err := buildHelmChart(inputs, testOpts)
	require.NoError(t, err)
	assert.Contains(t, parsePartials(files["_schemas.tpl"]), partialName("test.schema", block))
}

func ruleSchemaOneByteUnderMinBytesStaysInline(t *testing.T) {
	pad := testOpts.MinBytes - len(canonical(paddedSchema(0))) - 1
	require.GreaterOrEqual(t, pad, 1)
	block := paddedSchema(pad)
	require.Equal(t, testOpts.MinBytes-1, len(canonical(block)))
	dir := t.TempDir()
	mkdoc := func(name, tag string) map[string]interface{} {
		return crdDoc(name, map[string]interface{}{"type": "object", "properties": map[string]interface{}{
			"block": block,
			tag:     map[string]interface{}{"type": "string"},
		}})
	}
	inputs := []string{
		writeDoc(t, dir, "a.yaml", mkdoc("SmallA", "tagA")),
		writeDoc(t, dir, "b.yaml", mkdoc("SmallB", "tagB")),
	}
	files, err := buildHelmChart(inputs, testOpts)
	require.NoError(t, err)
	partials := parsePartials(files["_schemas.tpl"])
	assert.NotContains(t, partials, partialName("test.schema", block))
	for _, in := range inputs {
		assert.Empty(t, includeLine.FindAll(files[filepath.Base(in)], -1))
		assert.True(t, reflect.DeepEqual(parseDoc(t, mustRead(t, in)), parseDoc(t, files[filepath.Base(in)])))
	}
}

func ruleAPropertiesMapNeverBecomesAPartial(t *testing.T) {
	props, ok := containerSchema()["properties"].(map[string]interface{})
	require.True(t, ok)
	require.GreaterOrEqual(t, len(canonical(props)), testOpts.MinBytes)
	inputs := fixtureInputs(t)
	files, err := buildHelmChart(inputs, testOpts)
	require.NoError(t, err)
	assert.NotContains(t, parsePartials(files["_schemas.tpl"]), partialName("test.schema", props))
}

func ruleASchemaInsideAListNeverBecomesAPartial(t *testing.T) {
	entry := paddedSchema(64)
	require.GreaterOrEqual(t, len(canonical(entry)), testOpts.MinBytes)
	dir := t.TempDir()
	mkdoc := func(name, tag string) map[string]interface{} {
		return crdDoc(name, map[string]interface{}{"type": "object", "properties": map[string]interface{}{
			"choice": map[string]interface{}{"allOf": []interface{}{entry}},
			tag:      map[string]interface{}{"type": "string"},
		}})
	}
	inputs := []string{
		writeDoc(t, dir, "a.yaml", mkdoc("ListA", "tagA")),
		writeDoc(t, dir, "b.yaml", mkdoc("ListB", "tagB")),
	}
	files, err := buildHelmChart(inputs, testOpts)
	require.NoError(t, err)
	assert.NotContains(t, parsePartials(files["_schemas.tpl"]), partialName("test.schema", entry))
}

func ruleANestedSchemaUnderItemsStaysEligible(t *testing.T) {
	ports, ok := containerSchema()["properties"].(map[string]interface{})["ports"].(map[string]interface{})
	require.True(t, ok)
	items, ok := ports["items"].(map[string]interface{})
	require.True(t, ok)
	require.GreaterOrEqual(t, len(canonical(items)), testOpts.MinBytes)
	inputs := fixtureInputs(t)
	files, err := buildHelmChart(inputs, testOpts)
	require.NoError(t, err)
	assert.Contains(t, parsePartials(files["_schemas.tpl"]), partialName("test.schema", items))
}

func ruleAnIdenticalSchemaInTwoFilesBecomesOneTopPartial(t *testing.T) {
	spec := map[string]interface{}{"type": "object", "properties": map[string]interface{}{
		"engine": podSchema(),
	}}
	root := map[string]interface{}{"type": "object", "properties": map[string]interface{}{
		"spec": spec,
	}}
	dir := t.TempDir()
	inputs := []string{
		writeDoc(t, dir, "a.yaml", crdDoc("RootA", spec)),
		writeDoc(t, dir, "b.yaml", crdDoc("RootB", spec)),
	}
	files, err := buildHelmChart(inputs, testOpts)
	require.NoError(t, err)
	partials := parsePartials(files["_schemas.tpl"])
	rootName := partialName("test.schema", root)
	assert.Contains(t, partials, rootName)
	assert.Equal(t, 1, len(includeLine.FindAll(files["a.yaml"], -1)))
	assert.Equal(t, 1, len(includeLine.FindAll(files["b.yaml"], -1)))
	assert.Contains(t, string(files["a.yaml"]), `{{- include "`+rootName+`"`)
	assert.Contains(t, string(files["b.yaml"]), `{{- include "`+rootName+`"`)
}

func ruleARepeatedSchemaStaysInlineInsideAList(t *testing.T) {
	entry := paddedSchema(64)
	require.GreaterOrEqual(t, len(canonical(entry)), testOpts.MinBytes)
	dir := t.TempDir()
	a := crdDoc("BothA", map[string]interface{}{"type": "object", "properties": map[string]interface{}{
		"block":  entry,
		"choice": map[string]interface{}{"allOf": []interface{}{entry}},
		"tagA":   map[string]interface{}{"type": "string"},
	}})
	b := crdDoc("BothB", map[string]interface{}{"type": "object", "properties": map[string]interface{}{
		"block": entry,
		"tagB":  map[string]interface{}{"type": "string"},
	}})
	inputs := []string{writeDoc(t, dir, "a.yaml", a), writeDoc(t, dir, "b.yaml", b)}
	files, err := buildHelmChart(inputs, testOpts)
	require.NoError(t, err)
	partials := parsePartials(files["_schemas.tpl"])
	assert.Contains(t, partials, partialName("test.schema", entry))
	for _, in := range inputs {
		got := parseDoc(t, []byte(expandIncludes(t, string(files[filepath.Base(in)]), partials)))
		assert.True(t, reflect.DeepEqual(parseDoc(t, mustRead(t, in)), got), in)
	}
}

func ruleDefineBlocksRunInNameOrder(t *testing.T) {
	inputs := fixtureInputs(t)
	files, err := buildHelmChart(inputs, testOpts)
	require.NoError(t, err)
	var names []string
	for _, m := range defineBlock.FindAllSubmatch(files["_schemas.tpl"], -1) {
		names = append(names, string(m[1]))
	}
	require.NotEmpty(t, names)
	for i := 1; i < len(names); i++ {
		assert.Greater(t, names[i], names[i-1], "defines out of order")
	}
}

func ruleAPartialBodyIncludesThePartialsItHolds(t *testing.T) {
	inputs := fixtureInputs(t)
	files, err := buildHelmChart(inputs, testOpts)
	require.NoError(t, err)
	partials := parsePartials(files["_schemas.tpl"])
	pod := partialName("test.schema", podSchema())
	wrapper := partialName("test.schema", map[string]interface{}{"type": "array", "items": containerSchema()})
	container := partialName("test.schema", containerSchema())
	resources := partialName("test.schema", resourcesSchema())
	require.Contains(t, partials, pod)
	require.Contains(t, partials, wrapper)
	require.Contains(t, partials, container)
	assert.Contains(t, partials[pod], `{{- include "`+wrapper+`"`)
	assert.Contains(t, partials[pod], `{{- include "`+resources+`"`)
	assert.Contains(t, partials[wrapper], `{{- include "`+container+`"`)
	assert.Contains(t, partials[container], `{{- include "`+resources+`"`)
}

func ruleInputOrderChangesNoOutputByte(t *testing.T) {
	inputs := fixtureInputs(t)
	first, err := buildHelmChart(inputs, testOpts)
	require.NoError(t, err)
	second, err := buildHelmChart([]string{inputs[1], inputs[0]}, testOpts)
	require.NoError(t, err)
	require.Equal(t, len(first), len(second))
	for name, data := range first {
		assert.True(t, bytes.Equal(data, second[name]), "%s differs with input order", name)
	}
}

func ruleThePartialsFileKeepsItsHeaderWithNoPartials(t *testing.T) {
	inputs := fixtureInputs(t)
	opts := testOpts
	opts.MinBytes = 1 << 20
	files, err := buildHelmChart(inputs, opts)
	require.NoError(t, err)
	assert.Empty(t, parsePartials(files["_schemas.tpl"]))
	assert.Contains(t, string(files["_schemas.tpl"]), "Schema subtrees shared by the CRD templates")
}

func ruleEveryDefineBodyHoldsAnObject(t *testing.T) {
	inputs := fixtureInputs(t)
	files, err := buildHelmChart(inputs, testOpts)
	require.NoError(t, err)
	partials := parsePartials(files["_schemas.tpl"])
	require.NotEmpty(t, partials)
	for name, body := range partials {
		expanded := expandIncludes(t, body, partials)
		doc := map[string]interface{}{}
		require.NoError(t, yaml.Unmarshal([]byte(expanded), &doc), name)
		assert.NotEmpty(t, doc, name)
	}
}
func TestBuildHelmChartRejectsTemplateDelimiters(t *testing.T) {
	dir := t.TempDir()
	doc := crdDoc("Gamma", map[string]interface{}{
		"type":    "string",
		"pattern": "^{{.*}}$",
	})
	_, err := buildHelmChart([]string{writeDoc(t, dir, "g.yaml", doc)}, testOpts)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "template delimiter")
}

func TestBuildHelmChartRejectsNonCRD(t *testing.T) {
	dir := t.TempDir()
	doc := map[string]interface{}{"apiVersion": "v1", "kind": "ConfigMap", "metadata": map[string]interface{}{"name": "x"}}
	_, err := buildHelmChart([]string{writeDoc(t, dir, "cm.yaml", doc)}, testOpts)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "CustomResourceDefinition")
}

func TestRunHelmChartWritesFiles(t *testing.T) {
	inputs := fixtureInputs(t)
	out := t.TempDir()
	args := append([]string{"--out", out, "--partials", "_schemas.tpl", "--min-bytes", "100", "--prefix", "test.schema"}, inputs...)
	require.NoError(t, runHelmChart(args))
	for _, name := range []string{"a.yaml", "b.yaml", "_schemas.tpl"} {
		_, err := os.Stat(filepath.Join(out, name))
		assert.NoError(t, err, name)
	}
	assert.Error(t, runHelmChart([]string{"--out", out}), "inputs are required")
	assert.Error(t, runHelmChart(inputs), "--out is required")
}
