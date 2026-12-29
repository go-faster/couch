package cli

import (
	"flag"

	"github.com/go-faster/couch/internal/mtls"
)

// TLSFlags registers the certificate, key and CA paths.
func TLSFlags(flags *flag.FlagSet, files *mtls.Files) {
	flags.StringVar(&files.Cert, "tls-cert", "", "TLS certificate PEM file")
	flags.StringVar(&files.Key, "tls-key", "", "TLS private key PEM file")
	flags.StringVar(&files.CA, "tls-ca", "", "TLS CA bundle PEM file")
}
