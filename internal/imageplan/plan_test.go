package imageplan

import (
	"bytes"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const (
	configManifest = `{"version":1,"transfer_id":"00000000000000000000000000000001",` +
		`"group":"239.255.42.99:5000","size":12,"sha256":"` +
		`aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}`
	imageManifest = `{"version":1,"transfer_id":"00000000000000000000000000000002",` +
		`"group":"239.255.42.99:5000","size":42,"sha256":"` +
		`bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}`
	fixture = `{"version":1,"name":"couch-demo:local","media_type":"application/vnd.oci.image.manifest.v1+json",` +
		`"transfers":[` + configManifest + "," + imageManifest + "]}"
)

type readCase struct {
	name string
	data string
	ok   bool
}

func readCases() []readCase {
	const probe = `"probe_id":"00000000000000000000000000000003",`
	withProbe := strings.Replace(fixture, `"transfers"`, probe+`"transfers"`, 1)
	return []readCase{
		{name: "image plan", data: fixture, ok: true},
		{name: "image plan with channel probe", data: withProbe, ok: true},
		{name: "probe ID collides with blob", data: strings.Replace(withProbe, "00000000000000000000000000000003", "00000000000000000000000000000001", 1)},
		{name: "oversized probe ID", data: strings.Replace(withProbe, "00000000000000000000000000000003", strings.Repeat("a", 64), 1)},
		{name: "multiple channels with one probe", data: strings.Replace(withProbe, "239.255.42.99", "239.255.42.100", 1)},
		{name: "invalid JSON", data: "{"},
		{name: "wrong version", data: strings.Replace(fixture, "version\":1", "version\":2", 1)},
		{name: "missing config", data: strings.Replace(fixture, configManifest+",", "", 1)},
		{name: "duplicate transfer", data: strings.Replace(fixture, imageManifest, configManifest, 1)},
		{
			name: "duplicate digest",
			data: strings.Replace(fixture, strings.Repeat("b", 64), strings.Repeat("a", 64), 1),
		},
		{name: "bad blob manifest", data: strings.Replace(fixture, "239.255.42.99", "127.0.0.1", 1)},
		{name: "too large", data: fixture + strings.Repeat(" ", maxPlanSize)},
	}
}

func TestRead(t *testing.T) {
	t.Parallel()

	for _, tt := range readCases() {
		t.Run(tt.name, func(t *testing.T) {
			p, err := Read(strings.NewReader(tt.data))
			if !tt.ok {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, "sha256:"+strings.Repeat("b", 64), p.Target().Digest.String())
			require.Equal(t, int64(42), p.Target().Size)
			var encoded bytes.Buffer
			require.NoError(t, p.Write(&encoded))
			require.JSONEq(t, tt.data, encoded.String())
		})
	}
}

func FuzzRead(f *testing.F) {
	for _, tt := range readCases() {
		f.Add(tt.data)
	}
	f.Fuzz(func(t *testing.T, data string) {
		p, err := Read(strings.NewReader(data))
		if err != nil {
			return
		}
		var encoded bytes.Buffer
		require.NoError(t, p.Write(&encoded))
		got, err := Read(&encoded)
		require.NoError(t, err)
		require.Equal(t, p, got)
	})
}
