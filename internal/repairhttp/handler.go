package repairhttp

import (
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/go-faster/couch/internal/protocol"
)

// Handler serves a single immutable blob at its digest URL.
// The caller must verify src against manifest before serving it.
func Handler(manifest protocol.Manifest, src io.ReaderAt) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+blobPath(manifest.Digest), func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("ETag", fmt.Sprintf(`"sha256:%x"`, manifest.Digest))
		content := io.NewSectionReader(src, 0, manifest.Size)
		http.ServeContent(w, r, "", time.Time{}, content)
	})
	return mux
}

func blobPath(digest [sha256.Size]byte) string {
	return fmt.Sprintf("/blobs/sha256:%x", digest)
}
