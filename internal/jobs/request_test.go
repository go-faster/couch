package jobs

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const requestJSON = `{"image":"example.test/demo:local","platform":"linux/amd64","agents":["alice","bob"]}`

type requestCase struct {
	name string
	data string
	ok   bool
}

func requestCases() []requestCase {
	return []requestCase{
		{name: "valid", data: requestJSON, ok: true},
		{name: "invalid json", data: "{"},
		{name: "trailing json", data: requestJSON + "{}"},
		{name: "missing platform", data: strings.Replace(requestJSON, "linux/amd64", "", 1)},
		{name: "duplicate target", data: strings.Replace(requestJSON, "bob", "alice", 1)},
		{name: "invalid target", data: strings.Replace(requestJSON, "bob", "../bob", 1)},
		{name: "oversized", data: requestJSON + strings.Repeat(" ", maxRequestSize)},
	}
}

func TestReadRequest(t *testing.T) {
	t.Parallel()

	for _, tt := range requestCases() {
		t.Run(tt.name, func(t *testing.T) {
			got, err := readRequest(strings.NewReader(tt.data))
			if !tt.ok {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, Request{Image: "example.test/demo:local", Platform: "linux/amd64", Agents: []string{"alice", "bob"}}, got)
		})
	}
}

func FuzzReadRequest(f *testing.F) {
	for _, tt := range requestCases() {
		f.Add(tt.data)
	}
	f.Fuzz(func(t *testing.T, data string) {
		req, err := readRequest(strings.NewReader(data))
		if err != nil {
			return
		}
		encoded, err := json.Marshal(req)
		require.NoError(t, err)
		got, err := readRequest(bytes.NewReader(encoded))
		if len(encoded) <= maxRequestSize {
			require.NoError(t, err)
			require.Equal(t, req, got)
		}
	})
}
