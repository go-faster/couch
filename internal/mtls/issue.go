package mtls

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"
)

// Identity describes a client role and, for a serving distributor, the
// address agents use to connect.
type Identity struct {
	Role string
	ID   string
	DNS  string
	IP   string
}

// Template builds the same identity for local signing and cert-manager.
func (i Identity) Template() (*x509.Certificate, error) {
	cert := &x509.Certificate{KeyUsage: x509.KeyUsageDigitalSignature}
	switch role(i.Role) {
	case agent, distributor, operator:
		if !ValidID(i.ID) {
			return nil, errors.New("expected a valid Couch identity with -id")
		}
		cert.URIs = []*url.URL{{Scheme: "spiffe", Host: "couch", Path: "/" + i.Role + "/" + i.ID}}
		cert.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	case "coordinator":
		if i.ID != "" || i.DNS == "" && i.IP == "" {
			return nil, errors.New("coordinator requires a server address and no identity")
		}
	default:
		return nil, errors.New("expected agent, distributor, operator or coordinator role")
	}
	if i.DNS == "" && i.IP == "" {
		return cert, nil
	}
	if i.Role != "distributor" && i.Role != "coordinator" {
		return nil, errors.New("server addresses require a distributor or coordinator")
	}
	if i.DNS != "" {
		if net.ParseIP(i.DNS) != nil || len(validation.IsDNS1123Subdomain(strings.ToLower(i.DNS))) != 0 {
			return nil, errors.New("invalid DNS name")
		}
		cert.DNSNames = []string{i.DNS}
	}
	if i.IP != "" {
		ip := net.ParseIP(i.IP)
		if ip == nil {
			return nil, errors.New("invalid IP address")
		}
		cert.IPAddresses = []net.IP{ip}
	}
	cert.ExtKeyUsage = append(cert.ExtKeyUsage, x509.ExtKeyUsageServerAuth)
	return cert, nil
}

// NewCA creates a dedicated offline signing authority.
func NewCA(dir string, duration time.Duration) error {
	ca := &x509.Certificate{
		Subject: pkix.Name{CommonName: "Couch CA"}, IsCA: true, BasicConstraintsValid: true,
		MaxPathLenZero: true, KeyUsage: x509.KeyUsageCertSign,
	}
	return issue(dir, ca, nil, duration)
}

// Issue signs one leaf and writes only the leaf key and public trust anchor.
func (i Identity) Issue(caDir, dir string, duration time.Duration) error {
	cert, err := i.Template()
	if err != nil {
		return err
	}
	ca, err := tls.LoadX509KeyPair(filepath.Join(caDir, "ca.crt"), filepath.Join(caDir, "ca.key"))
	if err != nil {
		return fmt.Errorf("load CA: %w", err)
	}
	if !ca.Leaf.IsCA || ca.Leaf.KeyUsage&x509.KeyUsageCertSign == 0 || len(ca.Certificate) != 1 {
		return errors.New("expected one signing CA certificate")
	}
	return issue(dir, cert, &ca, duration)
}

func issue(dir string, cert *x509.Certificate, ca *tls.Certificate, duration time.Duration) error {
	if dir == "" || duration < time.Second {
		return errors.New("expected an output directory and positive duration")
	}
	now := time.Now().UTC().Truncate(time.Second)
	cert.NotBefore, cert.NotAfter = now.Add(-time.Minute), now.Add(duration)
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return err
	}
	cert.SerialNumber = serial.Add(serial, big.NewInt(1))
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return err
	}
	issuer, signingKey := cert, any(key)
	if ca != nil {
		issuer, signingKey = ca.Leaf, ca.PrivateKey
		if now.Before(issuer.NotBefore) || cert.NotAfter.After(issuer.NotAfter) {
			return errors.New("certificate validity exceeds the CA lifetime")
		}
		if cert.NotBefore.Before(issuer.NotBefore) {
			cert.NotBefore = issuer.NotBefore
		}
	}
	der, err := x509.CreateCertificate(rand.Reader, cert, issuer, pub, signingKey)
	if err != nil {
		return fmt.Errorf("issue certificate: %w", err)
	}
	encoded, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return fmt.Errorf("marshal private key: %w", err)
	}
	certificate := pem.Block{Type: "CERTIFICATE", Bytes: der}
	privateKey := pem.Block{Type: "PRIVATE KEY", Bytes: encoded}
	if ca == nil {
		return writeIdentity(dir, map[string]pem.Block{"ca.crt": certificate, "ca.key": privateKey})
	}
	return writeIdentity(dir, map[string]pem.Block{
		"ca.crt":  {Type: "CERTIFICATE", Bytes: issuer.Raw},
		"tls.crt": certificate,
		"tls.key": privateKey,
	})
}

func writeIdentity(dir string, files map[string]pem.Block) error {
	if err := os.Mkdir(dir, 0o700); err != nil {
		return fmt.Errorf("create new certificate directory: %w", err)
	}
	for name, block := range files {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, pem.EncodeToMemory(&block), 0o600); err != nil {
			for file := range files {
				_ = os.Remove(filepath.Join(dir, file))
			}
			_ = os.Remove(dir)
			return fmt.Errorf("write %s: %w", name, err)
		}
	}
	return nil
}
