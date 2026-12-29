package cli

import (
	"fmt"
	"os"

	"github.com/go-faster/sdk/cliversion"
)

// WriteVersion prints the release version or the local build revision.
func WriteVersion(version string) error {
	if version == "" {
		info, _ := cliversion.GetInfo("github.com/go-faster/couch")
		version = info.Version
	}
	_, err := fmt.Fprintln(os.Stdout, version)
	return err
}
