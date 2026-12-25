package main

import (
	"context"
	"crypto/rand"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/go-faster/couch/internal/jobs"
	"github.com/go-faster/couch/internal/mtls"
)

func submit(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("couch submit", flag.ContinueOnError)
	address := flags.String("coordinator", "http://127.0.0.1:8080", "coordinator daemon base URL")
	image := flags.String("image", "", "image name in source containerd or an OCI registry")
	registry := flags.Bool("registry", false, "fetch the image from an OCI registry")
	platform := flags.String("platform", "", "image platform (for example linux/amd64)")
	agents := flags.String("agents", "", "comma-separated target agent IDs")
	key := flags.String("idempotency-key", "", "reuse this key to retry the same submission")
	var tlsFiles mtls.Files
	tlsFlags(flags, &tlsFiles)
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *image == "" || *platform == "" || *agents == "" {
		return errors.New("submit requires -image, -platform, and -agents")
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	client, err := tlsFiles.Client()
	if err != nil {
		return err
	}
	if *key == "" {
		*key = rand.Text()
	}
	job, err := (jobs.Client{HTTP: client}).SubmitWithKey(ctx, *address, jobs.Request{
		Image:    *image,
		Platform: *platform,
		Agents:   splitAgents(*agents),
		Registry: *registry,
	}, *key)
	if err != nil {
		return fmt.Errorf("submit with idempotency key %q: %w", *key, err)
	}
	_, err = fmt.Fprintln(os.Stdout, job)
	return err
}

func jobStatus(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("couch status", flag.ContinueOnError)
	job := flags.String("job", "", "job URL printed by couch submit")
	var tlsFiles mtls.Files
	tlsFlags(flags, &tlsFiles)
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *job == "" {
		return errors.New("status requires -job")
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	client, err := tlsFiles.Client()
	if err != nil {
		return err
	}
	return (jobs.Client{HTTP: client}).WriteStatus(ctx, *job, os.Stdout)
}
