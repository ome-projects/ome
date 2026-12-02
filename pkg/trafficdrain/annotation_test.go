package trafficdrain

import (
	"encoding/json"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"sigs.k8s.io/ome/pkg/constants"
)

func TestParse(t *testing.T) {
	t.Run("valid overrides are sorted by ID", func(t *testing.T) {
		got, err := Parse(`{
			"drain-z":{"reason":"second hold","cluster":"cluster-b"},
			"drain-a":{"cluster":"cluster-a","reason":"first hold"}
		}`)
		require.NoError(t, err)
		assert.Equal(t, []Override{
			{ID: "drain-a", Cluster: "cluster-a", Reason: "first hold"},
			{ID: "drain-z", Cluster: "cluster-b", Reason: "second hold"},
		}, got)
	})

	t.Run("two hold keys differ only in case", func(t *testing.T) {
		got, err := Parse(`{"hold":{"cluster":"a","reason":"one"},"Hold":{"cluster":"b","reason":"two"}}`)
		require.NoError(t, err)
		assert.Equal(t, []Override{
			{ID: "Hold", Cluster: "b", Reason: "two"},
			{ID: "hold", Cluster: "a", Reason: "one"},
		}, got)
	})

	t.Run("empty object means no overrides", func(t *testing.T) {
		got, err := Parse(`{}`)
		require.NoError(t, err)
		assert.Equal(t, []Override{}, got)
	})

	tests := []struct {
		name string
		raw  string
		want string
	}{
		{name: "empty", raw: ``, want: "decode top-level object: EOF"},
		{name: "array", raw: `[]`, want: "top-level value must be a JSON object keyed by override ID"},
		{name: "null", raw: `null`, want: "top-level value must be a JSON object keyed by override ID"},
		{name: "opening brace inside a string", raw: `"{"`, want: "top-level value must be a JSON object keyed by override ID"},
		{name: "opening brace inside a hold string", raw: `{"drain":"{"}`, want: `override "drain" must be a JSON object`},
		{name: "duplicate ID", raw: `{"drain":{"cluster":"a","reason":"one"},"drain":{"cluster":"b","reason":"two"}}`, want: `duplicate override ID "drain"`},
		{name: "empty ID", raw: `{"":{"cluster":"a","reason":"one"}}`, want: "override ID must be non-empty"},
		{name: "whitespace ID", raw: `{" drain":{"cluster":"a","reason":"one"}}`, want: "override ID must not have leading or trailing whitespace"},
		{name: "non-object override", raw: `{"drain":"cluster-a"}`, want: `override "drain" must be a JSON object`},
		{name: "missing cluster", raw: `{"drain":{"reason":"one"}}`, want: `override "drain" cluster must be non-empty`},
		{name: "missing reason", raw: `{"drain":{"cluster":"a"}}`, want: `override "drain" reason must be non-empty`},
		{name: "empty reason", raw: `{"drain":{"cluster":"a","reason":" "}}`, want: `override "drain" reason must be non-empty`},
		{name: "whitespace cluster", raw: `{"drain":{"cluster":" a","reason":"one"}}`, want: `override "drain" cluster must not have leading or trailing whitespace`},
		{name: "unknown field", raw: `{"drain":{"cluster":"a","reason":"one","weight":"0"}}`, want: `override "drain" has unknown field "weight"`},
		{name: "duplicate field", raw: `{"drain":{"cluster":"a","cluster":"b","reason":"one"}}`, want: `override "drain" has duplicate field "cluster"`},
		{name: "non-string field", raw: `{"drain":{"cluster":1,"reason":"one"}}`, want: `override "drain" field "cluster" must be a string: json: cannot unmarshal number into Go value of type string`},
		{name: "trailing data", raw: `{} {}`, want: "unexpected trailing JSON token {"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := Parse(tc.raw)
			require.EqualError(t, err, tc.want)
			assert.Nil(t, got)
		})
	}
}

// TestReadObject checks the keys passed to the member reader and the error each object level reports.
func TestReadObject(t *testing.T) {
	tests := []struct {
		name, input             string
		keys                    []string
		topError, overrideError string
	}{
		{"missing opening brace", ``, nil, "decode top-level object: EOF", `override "drain": decode object: EOF`},
		{"scalar in place of object", `null`, nil, "top-level value must be a JSON object keyed by override ID", `override "drain" must be a JSON object`},
		{"array in place of object", `[]`, nil, "top-level value must be a JSON object keyed by override ID", `override "drain" must be a JSON object`},
		{"unquoted key", `{"a":1,7:2}`, []string{"a"}, "decode override ID: invalid character '7' looking for beginning of object key string", `override "drain": decode field: invalid character '7' looking for beginning of object key string`},
		{"non-string key token", `{"a":[1]}`, []string{"a"}, "override ID must be a JSON object key", `override "drain" field name must be a string`},
		{"repeated key before invalid value", `{"a":1,"b":2,"\u0061":]}`, []string{"a", "b"}, `duplicate override ID "a"`, `override "drain" has duplicate field "a"`},
		{"member refuses value", `{"a":1,"b":?,"c":3}`, []string{"a", "b"}, "invalid character '?' looking for beginning of value", "invalid character '?' looking for beginning of value"},
		{"missing closing brace", `{"a":1`, []string{"a"}, "close top-level object: EOF", `override "drain": close object: EOF`},
		{"mismatched closing bracket", `{"a":1]`, []string{"a"}, "close top-level object: invalid character ']' after object key:value pair", `override "drain": close object: invalid character ']' after object key:value pair`},
		{"array closes before object", `{"a":[]}`, []string{"a"}, "top-level value must end with a JSON object", `override "drain" must end with a JSON object`},
		{"empty object", `{}`, nil, "", ""},
		{"one member", `{"a":1}`, []string{"a"}, "", ""},
		{"several members in input order", `{"z":1,"a":2,"b":3}`, []string{"z", "a", "b"}, "", ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			checkObjectRead(t, test.input, topLevelErrors, test.keys, test.topError)
			checkObjectRead(t, test.input, overrideErrors("drain"), test.keys, test.overrideError)
		})
	}
}

// checkObjectRead reads one token per value so an open array can supply a number or its closing bracket.
func checkObjectRead(t *testing.T, input string, messages objectErrors, wantKeys []string, wantError string) {
	t.Helper()
	decoder := json.NewDecoder(strings.NewReader(input))
	var keys []string
	var memberError error
	err := readObject(decoder, messages, func(key string) error {
		keys = append(keys, key)
		_, memberError = decoder.Token()
		return memberError
	})
	assert.Equal(t, wantKeys, keys)
	if wantError == "" {
		require.NoError(t, err)
		assert.Equal(t, int64(len(input)), decoder.InputOffset())
		return
	}
	require.EqualError(t, err, wantError)
	if memberError != nil {
		assert.Same(t, memberError, err)
	}
}

func TestParseKeepsDecoderErrors(t *testing.T) {
	tests := []struct {
		name, input string
		endsEarly   bool
	}{
		{"outer opening token", ``, true},
		{"inner opening token", `{"a":`, true},
		{"outer key", `{7:0}`, false},
		{"inner key", `{"a":{7:0}}`, false},
		{"outer closing token", `{`, true},
		{"inner closing token", `{"a":{`, true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := Parse(test.input)
			if test.endsEarly {
				require.ErrorIs(t, err, io.EOF)
				return
			}
			var syntaxError *json.SyntaxError
			require.ErrorAs(t, err, &syntaxError)
		})
	}
}

func TestFromAnnotations(t *testing.T) {
	got, err := FromAnnotations(nil)
	require.NoError(t, err)
	assert.Nil(t, got)

	got, err = FromAnnotations(map[string]string{
		constants.TrafficDrainAnnotation: `{"drain":{"cluster":"a","reason":"mitigation"}}`,
	})
	require.NoError(t, err)
	assert.Equal(t, []Override{{ID: "drain", Cluster: "a", Reason: "mitigation"}}, got)
}

func TestReadObjectStopsAtRejectedToken(t *testing.T) {
	messages := topLevelErrors
	messages.open = func(error) error { return nil }
	messages.notObject = func() error { return nil }
	messages.key = func(error) error { return nil }
	messages.keyNotString = func() error { return nil }
	messages.duplicateKey = func(string) error { return nil }

	tests := []struct {
		name, input, consumed string
		keys                  []string
	}{
		{"opening token", ``, ``, nil},
		{"opening bracket", `["a",1]`, `[`, nil},
		{"unquoted key", `{"a":1,7:2}`, `{"a":1,`, []string{"a"}},
		{"number in place of a key", `{"a":[1]}`, `{"a":[1`, []string{"a"}},
		{"repeated key", `{"a":1,"a":2}`, `{"a":1,"a"`, []string{"a"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			decoder := json.NewDecoder(strings.NewReader(test.input))
			var keys []string
			err := readObject(decoder, messages, func(key string) error {
				keys = append(keys, key)
				_, err := decoder.Token()
				return err
			})
			require.NoError(t, err)
			assert.Equal(t, test.keys, keys)
			assert.Equal(t, int64(len(test.consumed)), decoder.InputOffset())
		})
	}
}
