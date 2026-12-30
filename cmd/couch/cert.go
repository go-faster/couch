package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/go-faster/couch/internal/mtls"
)

func certificate(args []string, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("expected couch cert ca, issue or request")
	}
	flags := flag.NewFlagSet("couch cert "+args[0], flag.ContinueOnError)
	switch args[0] {
	case "ca":
		dir := flags.String("out", "", "new private directory for ca.crt and ca.key")
		duration := flags.Duration("duration", 365*24*time.Hour, "CA validity")
		if err := flags.Parse(args[1:]); err != nil {
			return err
		}
		if flags.NArg() != 0 || *dir == "" {
			return errors.New("cert ca requires -out")
		}
		return mtls.NewCA(*dir, *duration)
	case "issue", "request":
	default:
		return errors.New("expected couch cert ca, issue or request")
	}
	var id mtls.Identity
	flags.StringVar(&id.Role, "role", "", "agent, distributor, operator or coordinator")
	flags.StringVar(&id.ID, "id", "", "Couch client identity")
	flags.StringVar(&id.DNS, "dns", "", "server DNS name")
	flags.StringVar(&id.IP, "ip", "", "server IP address")
	if args[0] == "request" {
		return requestCertificate(flags, args[1:], &id, out)
	}
	ca := flags.String("ca", "", "directory containing ca.crt and ca.key")
	dir := flags.String("out", "", "new private directory for tls.crt, tls.key and ca.crt")
	duration := flags.Duration("duration", 24*time.Hour, "leaf validity")
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	if flags.NArg() != 0 || *ca == "" || *dir == "" {
		return errors.New("cert issue requires -ca and -out")
	}
	return id.Issue(*ca, *dir, *duration)
}

func requestCertificate(flags *flag.FlagSet, args []string, id *mtls.Identity, out io.Writer) error {
	name := flags.String("name", "", "name of the Certificate and its Secret")
	namespace := flags.String("namespace", "couch-system", "namespace of the Certificate")
	issuer := flags.String("issuer", "couch-issuer", "cert-manager issuer name")
	kind := flags.String("issuer-kind", "Issuer", "Issuer or ClusterIssuer")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || len(validation.IsDNS1123Subdomain(*name)) != 0 || len(validation.IsDNS1123Label(*namespace)) != 0 ||
		len(validation.IsDNS1123Subdomain(*issuer)) != 0 || (*kind != "Issuer" && *kind != "ClusterIssuer") {
		return errors.New("expected a valid -name, namespace and issuer")
	}
	cert, err := id.Template()
	if err != nil {
		return err
	}
	usages := []string{"digital signature"}
	spec := map[string]any{
		"secretName": *name,
		"issuerRef":  map[string]string{"name": *issuer, "kind": *kind, "group": "cert-manager.io"},
		"privateKey": map[string]any{"algorithm": "ECDSA", "size": 256, "rotationPolicy": "Always"},
	}
	if len(cert.URIs) > 0 {
		spec["uris"] = []string{cert.URIs[0].String()}
		usages = append(usages, "client auth")
	}
	if id.DNS != "" {
		spec["dnsNames"] = cert.DNSNames
	}
	if id.IP != "" {
		spec["ipAddresses"] = []string{cert.IPAddresses[0].String()}
	}
	if id.IP != "" || id.DNS != "" {
		usages = append(usages, "server auth")
	}
	spec["usages"] = usages
	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	if err := enc.Encode(map[string]any{
		"apiVersion": "cert-manager.io/v1", "kind": "Certificate",
		"metadata": map[string]string{"name": *name, "namespace": *namespace},
		"spec":     spec,
	}); err != nil {
		return fmt.Errorf("write certificate request: %w", err)
	}
	return nil
}
