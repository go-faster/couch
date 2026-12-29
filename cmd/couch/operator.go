package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/url"

	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/go-faster/couch/internal/jobs"
	"github.com/go-faster/couch/internal/mtls"
	"github.com/go-faster/couch/internal/operator"
)

func runOperator(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("couch operator", flag.ContinueOnError)
	namespace := flags.String("namespace", "", "namespace containing ImagePrewarm requests")
	address := flags.String("coordinator", "", "HTTPS coordinator base URL")
	kubeconfig := flags.String("kubeconfig", "", "explicit kubeconfig instead of in-cluster credentials")
	var files mtls.Files
	tlsFlags(flags, &files)
	if err := flags.Parse(args); err != nil {
		return err
	}
	coordinator, err := url.Parse(*address)
	if err != nil || coordinator.Scheme != "https" || coordinator.Hostname() == "" || coordinator.User != nil ||
		coordinator.RawQuery != "" || coordinator.ForceQuery || coordinator.Fragment != "" {
		return errors.New("operator requires an HTTPS coordinator URL without credentials, query or fragment")
	}
	if *namespace == "" || !files.Enabled() || flags.NArg() != 0 {
		return errors.New("operator requires a namespace and mTLS credentials")
	}
	client, err := files.Client()
	if err != nil {
		return err
	}
	var config *rest.Config
	if *kubeconfig == "" {
		config, err = rest.InClusterConfig()
	} else {
		config, err = clientcmd.BuildConfigFromFlags("", *kubeconfig)
	}
	if err != nil {
		return fmt.Errorf("load operator Kubernetes credentials: %w", err)
	}
	return operator.Run(ctx, config, *namespace, coordinator.String(), jobs.Client{HTTP: client})
}
