package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/go-faster/couch/internal/containerdstore"
)

type registryOptions struct {
	hosts        string
	httpHost     string
	user         string
	passwordFile string
}

func (o *registryOptions) flags(flags *flag.FlagSet) {
	flags.StringVar(&o.hosts, "registry-hosts", "", "comma-separated OCI registry hosts allowed for registry jobs")
	flags.StringVar(&o.httpHost, "registry-http-host", "", "allow plaintext HTTP for this registry host")
	flags.StringVar(&o.user, "registry-user", "", "username for a single configured registry host")
	flags.StringVar(&o.passwordFile, "registry-password-file", "", "file containing the registry password")
}

func (o registryOptions) config() (containerdstore.Registry, error) {
	var config containerdstore.Registry
	for _, host := range strings.Split(o.hosts, ",") {
		host = strings.TrimSpace(host)
		if host != "" {
			config.Hosts = append(config.Hosts, host)
		}
	}
	if o.httpHost != "" && !slices.Contains(config.Hosts, o.httpHost) {
		return config, errors.New("registry-http-host must be listed in registry-hosts")
	}
	config.HTTPHost = o.httpHost
	if o.user == "" && o.passwordFile == "" {
		return config, nil
	}
	if o.user == "" || o.passwordFile == "" || len(config.Hosts) != 1 || o.httpHost != "" {
		return config, errors.New("registry credentials require one HTTPS registry host, a username, and a password file")
	}
	password, err := os.ReadFile(o.passwordFile) // #nosec G304 -- Explicit operator-supplied password file.
	if err != nil {
		return config, fmt.Errorf("read registry password file: %w", err)
	}
	config.User = o.user
	config.Password = strings.TrimRight(string(password), "\r\n")
	if config.Password == "" {
		return config, errors.New("registry password file is empty")
	}
	return config, nil
}
