// Package mtls authenticates operators and agents on Couch's HTTP control plane.
package mtls

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http"
	"regexp"
	"strings"
)

type role string

const (
	operator    role = "operator"
	agent       role = "agent"
	distributor role = "distributor"
)

var validID = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,62}$`)

type identity struct {
	role role
	id   string
}

type identityKey struct{}

// Authenticate binds a verified client certificate's Couch URI SAN to a request.
func Authenticate(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id, err := peerIdentity(r)
		if err != nil {
			http.Error(w, "a verified Couch client identity is required", http.StatusUnauthorized)
			return
		}
		ctx := context.WithValue(r.Context(), identityKey{}, id)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func peerIdentity(r *http.Request) (identity, error) {
	if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 || len(r.TLS.VerifiedChains[0]) == 0 {
		return identity{}, errors.New("missing verified client certificate")
	}
	return certificateIdentity(r.TLS.VerifiedChains[0][0])
}

func certificateIdentity(cert *x509.Certificate) (identity, error) {
	var result identity
	for _, uri := range cert.URIs {
		if uri.Scheme != "spiffe" || uri.Host != "couch" {
			continue
		}
		kind, id, ok := strings.Cut(strings.TrimPrefix(uri.Path, "/"), "/")
		if !ok || !validID.MatchString(id) || uri.RawPath != "" || uri.RawQuery != "" ||
			uri.ForceQuery || uri.Fragment != "" || uri.User != nil || result.id != "" {
			return identity{}, errors.New("invalid or ambiguous Couch URI SAN")
		}
		switch role(kind) {
		case agent, operator, distributor:
			result = identity{role: role(kind), id: id}
		default:
			return identity{}, errors.New("unknown Couch identity role")
		}
	}
	if result.id == "" {
		return identity{}, errors.New("missing Couch URI SAN")
	}
	return result, nil
}

// DistributorID binds the local sender to the configured HTTPS certificate.
func DistributorID(config *tls.Config) (string, error) {
	if config == nil || len(config.Certificates) != 1 || config.Certificates[0].Leaf == nil {
		return "", errors.New("fleet requires a daemon certificate")
	}
	id, err := certificateIdentity(config.Certificates[0].Leaf)
	if err != nil || id.role != distributor {
		return "", errors.New("fleet requires a spiffe://couch/distributor/<id> URI SAN")
	}
	return id.id, nil
}

// VerifiedDistributor checks a distributor's client identity.
func VerifiedDistributor(ctx context.Context, name string) bool {
	id, ok := ctx.Value(identityKey{}).(identity)
	return ok && id.role == distributor && id.id == name
}

// VerifiedOperator requires a verified operator certificate.
func VerifiedOperator(ctx context.Context) bool {
	id, ok := ctx.Value(identityKey{}).(identity)
	return ok && id.role == operator
}

// ValidID checks the restricted node ID syntax.
func ValidID(id string) bool {
	return validID.MatchString(id)
}

// OperatorAllowed checks the operator role when authentication is enabled.
func OperatorAllowed(ctx context.Context) bool {
	id, verified := ctx.Value(identityKey{}).(identity)
	return !verified || id.role == operator
}

// OperatorID returns the verified operator identity, if present.
func OperatorID(ctx context.Context) string {
	id, _ := ctx.Value(identityKey{}).(identity)
	if id.role == operator {
		return id.id
	}
	return ""
}

// AgentAllowed checks the receiver identity when authentication is enabled.
func AgentAllowed(ctx context.Context, targets ...string) bool {
	id, verified := ctx.Value(identityKey{}).(identity)
	return !verified || matchesAgent(id, targets)
}

// VerifiedAgent requires an authenticated agent with the given ID.
func VerifiedAgent(ctx context.Context, agentID string) bool {
	id, verified := ctx.Value(identityKey{}).(identity)
	return verified && matchesAgent(id, []string{agentID})
}

// AgentID returns the verified receiver identity, if present.
func AgentID(ctx context.Context) string {
	id, _ := ctx.Value(identityKey{}).(identity)
	if id.role == agent {
		return id.id
	}
	return ""
}

func matchesAgent(id identity, targets []string) bool {
	if id.role != agent {
		return false
	}
	for _, target := range targets {
		if id.id == target {
			return true
		}
	}
	return false
}
