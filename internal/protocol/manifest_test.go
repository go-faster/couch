package protocol

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/netip"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const sampleManifest = `{"version":1,"transfer_id":"000102030405060708090a0b0c0d0e0f",` +
	`"group":"239.255.42.99:5000","size":1179,"sha256":"` +
	`0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"}`

func manifestCases() []struct {
	name  string
	json  string
	valid bool
} {
	replace := func(from, to string) string { return strings.Replace(sampleManifest, from, to, 1) }
	return []struct {
		name  string
		json  string
		valid bool
	}{
		{name: "valid", json: sampleManifest, valid: true},
		{name: "protected", json: replace(`"version":1`, `"version":2`), valid: true},
		{name: "Reed–Solomon", json: replace("{", `{"fec":"rs32-4",`), valid: true},
		{name: "unknown FEC", json: replace("{", `{"fec":"rs64-8",`)},
		{name: "empty blob", json: replace("1179", "0"), valid: true},
		{name: "maximum size", json: replace("1179", strconv.FormatInt(maxBlobSize, 10)), valid: true},
		{name: "oversized blob", json: replace("1179", strconv.FormatInt(maxBlobSize+1, 10))},
		{name: "negative size", json: replace("1179", "-1")},
		{name: "missing size", json: replace(`"size":1179,`, "")},
		{name: "wrong version", json: replace(`"version":1`, `"version":100`)},
		{name: "short ID", json: replace("00010203", "")},
		{name: "bad digest", json: replace("0123456789abcdef", "zzzzzzzzzzzzzzzz")},
		{name: "unicast", json: replace("239.255.42.99", "127.0.0.1")},
		{name: "IPv6", json: replace("239.255.42.99", "[ff02::1]")},
		{name: "zero port", json: replace(":5000", ":0")},
		{name: "bad group", json: replace("239.255.42.99:5000", "224.1.1.1")},
		{name: "bad json", json: "{"},
		{name: "trailing JSON", json: sampleManifest + " {}"},
		{name: "oversized manifest", json: sampleManifest + strings.Repeat(" ", maxManifestSize)},
	}
}

func TestManifest(t *testing.T) {
	t.Parallel()

	for _, tt := range manifestCases() {
		t.Run(tt.name, func(t *testing.T) {
			m, err := ReadManifest(strings.NewReader(tt.json))
			if !tt.valid {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			var encoded bytes.Buffer
			require.NoError(t, m.Write(&encoded))
			require.JSONEq(t, tt.json, encoded.String())
		})
	}
}

func TestManifestChunks(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		size  int64
		count uint32
		tail  int
	}{
		{size: 0, count: 0, tail: 0},
		{size: 1, count: 1, tail: 1},
		{size: ChunkSize, count: 1, tail: ChunkSize},
		{size: ChunkSize + 1, count: 2, tail: 1},
		{size: maxBlobSize, count: 1<<32 - 1, tail: ChunkSize},
	} {
		t.Run(fmt.Sprint(tt.size), func(t *testing.T) {
			m, err := NewManifest(netip.MustParseAddrPort("239.255.42.99:5000"), tt.size, sha256.Sum256(nil))
			require.NoError(t, err)
			require.Equal(t, tt.count, m.ChunkCount())
			require.Zero(t, m.ChunkLen(tt.count))
			if tt.count > 0 {
				require.Equal(t, tt.tail, m.ChunkLen(tt.count-1))
			}
		})
	}
}

func FuzzManifest(f *testing.F) {
	for _, tt := range manifestCases() {
		f.Add(tt.json)
	}
	f.Fuzz(func(t *testing.T, data string) {
		m, err := ReadManifest(strings.NewReader(data))
		if err != nil {
			return
		}
		var encoded bytes.Buffer
		require.NoError(t, m.Write(&encoded))
		require.True(t, json.Valid(encoded.Bytes()))
		decoded, err := ReadManifest(&encoded)
		require.NoError(t, err)
		require.Equal(t, m, decoded)
	})
}
