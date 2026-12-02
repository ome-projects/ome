// Package settings supplies installation settings to tests of the manager and its controllers.
package settings

import (
	_ "embed"
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"

	testingutils "sigs.k8s.io/ome/pkg/utils/testing"
)

//go:embed settings.tsv
var table string

type Row struct {
	Key, Manifest, Chart, Zero, Absent, Empty, Meaning string
}

func Rows(t *testing.T) map[string]Row {
	t.Helper()
	rows := map[string]Row{}
	for line := range strings.Lines(table) {
		if strings.HasPrefix(line, "#") {
			continue
		}
		cells := strings.Split(strings.TrimSuffix(line, "\n"), "\t")
		require.Len(t, cells, 7, "row %q", line)
		for _, cell := range cells {
			require.NotEmpty(t, cell, "row %q", line)
		}
		row := Row{cells[0], cells[1], cells[2], cells[3], cells[4], cells[5], cells[6]}
		require.Contains(t, []string{`""`, "0", "0s", "false", "[]", "{}"}, row.Zero,
			"%s must exercise an empty value or zero", row.Key)
		require.NotContains(t, rows, row.Key, "each key needs exactly one row")
		rows[row.Key] = row
	}
	return rows
}

func ErrorAfterStartup(t *testing.T, result string) string {
	t.Helper()
	message, ok := strings.CutPrefix(result, "later: ")
	require.True(t, ok, "the row must name the error the service sees")
	require.NotEmpty(t, strings.TrimSpace(message), "the row must include the controller error")
	return message
}

// ChartDeployConfigMap supplies the deployment defaults from the chart values.
func ChartDeployConfigMap(t *testing.T, deploy reflect.Type) *corev1.ConfigMap {
	t.Helper()
	var controller map[string]any
	require.NoError(t, testingutils.ShippedChartValue("ome.controller", &controller))
	block := map[string]any{"defaultDeploymentMode": controller["deploymentMode"]}
	for _, field := range reflect.VisibleFields(deploy) {
		key, _, _ := strings.Cut(field.Tag.Get("json"), ",")
		if value, ok := controller[key]; ok {
			block[key] = value
		}
	}
	data, err := json.Marshal(block)
	require.NoError(t, err)
	return &corev1.ConfigMap{Data: map[string]string{"deploy": string(data)}}
}

func ShippedConfigMap(t *testing.T) *corev1.ConfigMap {
	t.Helper()
	cm, err := testingutils.ShippedInferenceServiceConfigMap()
	require.NoError(t, err)
	return cm
}

// Fields visits the JSON fields of a block, including the fields of a relabeling list item.
func Fields(name string, block any) map[string]any {
	fields := map[string]any{}
	visitFields(fields, name, reflect.ValueOf(block))
	return fields
}

func visitFields(fields map[string]any, name string, v reflect.Value) {
	fields[name] = v.Interface()
	v = pointedSetting(v)
	if v.Kind() == reflect.Slice {
		name += "[]"
		if v.Len() == 0 {
			v = reflect.Zero(v.Type().Elem())
		} else {
			v = v.Index(0)
		}
		v = pointedSetting(v)
	}
	if v.Kind() != reflect.Struct || reflect.PointerTo(v.Type()).Implements(reflect.TypeFor[json.Unmarshaler]()) {
		return
	}
	for i := range v.NumField() {
		f := v.Type().Field(i)
		key, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		if f.IsExported() && key != "-" {
			if key == "" {
				key = f.Name
			}
			visitFields(fields, name+"."+key, v.Field(i))
		}
	}
}

// A missing pointer has the same field names as a populated value of its type.
func pointedSetting(v reflect.Value) reflect.Value {
	for v.Kind() == reflect.Pointer {
		if v.IsNil() {
			v = reflect.Zero(v.Type().Elem())
		} else {
			v = v.Elem()
		}
	}
	return v
}

// WithValue changes one JSON key in a fresh copy. An empty input removes the key.
func WithValue(t *testing.T, cm *corev1.ConfigMap, key, input string) *corev1.ConfigMap {
	t.Helper()
	cm = cm.DeepCopy()
	block, path, nested := strings.Cut(key, ".")
	if !nested {
		if input == "" {
			delete(cm.Data, block)
		} else {
			cm.Data[block] = input
		}
		return cm
	}
	root := map[string]any{}
	if data, exists := cm.Data[block]; exists {
		require.NoError(t, json.Unmarshal([]byte(data), &root))
	}
	keys := strings.Split(path, ".")
	parent := root
	for _, part := range keys[:len(keys)-1] {
		parent = childObject(parent, part)
	}
	field := keys[len(keys)-1]
	if input == "" {
		delete(parent, field)
	} else {
		var value any
		require.NoError(t, json.Unmarshal([]byte(input), &value))
		parent[field] = value
	}
	data, err := json.Marshal(root)
	require.NoError(t, err)
	cm.Data[block] = string(data)
	return cm
}

func childObject(parent map[string]any, part string) map[string]any {
	if key, list := strings.CutSuffix(part, "[]"); list {
		items, _ := parent[key].([]any)
		if len(items) == 0 {
			items = []any{map[string]any{}}
			parent[key] = items
		}
		return items[0].(map[string]any)
	}
	if parent[part] == nil {
		parent[part] = map[string]any{}
	}
	return parent[part].(map[string]any)
}

// EarlierConfigMap contains the installed deploy and podMonitor blocks. This installation has no servingRuntime block.
func EarlierConfigMap() *corev1.ConfigMap {
	return &corev1.ConfigMap{Data: map[string]string{
		"deploy": `{
			"defaultDeploymentMode":"RawDeployment",
			"replicas":{"defaultMinReplicas":1,"defaultMaxReplicas":{"engine":3,"decoder":3,"encoder":3,"router":2}}
		}`,
		"podMonitor": `{"path":"/metrics","interval":"10s","port":"metrics","fallbackPort":"http"}`,
	}}
}
