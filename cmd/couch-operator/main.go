package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/url"
	"os"

	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/go-faster/couch/internal/cli"
	"github.com/go-faster/couch/internal/jobs"
	"github.com/go-faster/couch/internal/mtls"
	"github.com/go-faster/couch/internal/operator"
)

// GoReleaser sets version for tagged builds and snapshots.
var version string

func main() {
	args := os.Args[1:]
	if len(args) == 1 && (args[0] == "version" || args[0] == "--version") {
		if err := cli.WriteVersion(version); err != nil {
			_, _ = fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	flags := flag.NewFlagSet("couch-operator", flag.ExitOnError)
	namespace := flags.String("namespace", "", "namespace containing ImagePrewarm requests")
	address := flags.String("coordinator", "", "HTTPS coordinator base URL")
	kubeconfig := flags.String("kubeconfig", "", "explicit kubeconfig instead of in-cluster credentials")
	var files mtls.Files
	cli.TLSFlags(flags, &files)
	if err := flags.Parse(args); err != nil {
		os.Exit(2)
	}
	if flags.NArg() != 0 {
		flags.Usage()
		os.Exit(2)
	}
	cli.RunService("couch-operator", func(ctx context.Context) error {
		return run(ctx, *namespace, *address, *kubeconfig, files)
	})
}

func run(ctx context.Context, namespace, address, kubeconfig string, files mtls.Files) error {
	coordinator, err := url.Parse(address)
	if err != nil || coordinator.Scheme != "https" || coordinator.Hostname() == "" || coordinator.User != nil ||
		coordinator.RawQuery != "" || coordinator.ForceQuery || coordinator.Fragment != "" {
		return errors.New("operator requires an HTTPS coordinator URL without credentials, query or fragment")
	}
	if namespace == "" || !files.Enabled() {
		return errors.New("operator requires a namespace and mTLS credentials")
	}
	client, err := files.Client()
	if err != nil {
		return err
	}
	var config *rest.Config
	if kubeconfig == "" {
		config, err = rest.InClusterConfig()
	} else {
		config, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
	}
	if err != nil {
		return fmt.Errorf("load operator Kubernetes credentials: %w", err)
	}
	return operator.Run(ctx, config, namespace, coordinator.String(), jobs.Client{HTTP: client})
}
