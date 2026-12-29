package imageplan

import (
	"bytes"
	"strings"
	"testing"

	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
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
	name      string
	data      string
	canonical string
	ok        bool
}

func readCases() []readCase {
	const probe = `"probe_id":"00000000000000000000000000000003",`
	withProbe := strings.Replace(fixture, `"transfers"`, probe+`"transfers"`, 1)
	shared := strings.Replace(withProbe, `"transfers"`, `"registrations":[{"name":"couch-demo:local","media_type":"application/vnd.oci.image.manifest.v1+json","index":1}],"transfers"`, 1)
	return []readCase{
		{name: "shared registration", data: shared, ok: true},
		{name: "registration out of range", data: strings.Replace(shared, `"index":1`, `"index":2`, 1)},
		{name: "registration on config", data: strings.Replace(shared, `"index":1`, `"index":0`, 1)},
		{name: "missing final registration", data: strings.Replace(shared, "couch-demo:local", "another", 1)},
		{name: "image plan", data: fixture, ok: true},
		{
			name:      "empty registrations",
			data:      strings.Replace(fixture, `"transfers"`, `"registrations":[],"transfers"`, 1),
			canonical: fixture,
			ok:        true,
		},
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

func TestSharedRegistrations(t *testing.T) {
	t.Parallel()

	p, err := Read(strings.NewReader(fixture))
	require.NoError(t, err)
	second := p.Transfers[1]
	second.Digest[0]++
	second.TransferID[0]++
	p.Transfers = append(p.Transfers, second)
	p.Registrations = []Registration{
		{Name: "first", Index: 1, MediaType: p.MediaType},
		{Name: p.Name, Index: 2, MediaType: p.MediaType},
	}
	var data bytes.Buffer
	require.NoError(t, p.Write(&data))
	got, err := Read(&data)
	require.NoError(t, err)
	var names []string
	register := func(name string, target ocispec.Descriptor) error {
		names = append(names, name)
		require.Equal(t, p.target(len(names), p.MediaType), target)
		return nil
	}
	require.NoError(t, got.Register(0, register))
	require.Empty(t, names)
	require.NoError(t, got.Register(1, register))
	require.Equal(t, []string{"first"}, names)
	require.NoError(t, got.Register(2, register))
	require.Equal(t, []string{"first", p.Name}, names)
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
			want := tt.data
			if tt.canonical != "" {
				want = tt.canonical
			}
			require.JSONEq(t, want, encoded.String())
			got, err := Read(&encoded)
			require.NoError(t, err)
			require.Equal(t, p, got)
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
