package access

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"

	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

const MaxInventoryTokenBytes = 8 << 10

// InventoryAdmission authorizes only a Gateway inventory read, not invocation.
// Unlike Admission it does not claim an Agent Board credential was presented.
type InventoryAdmission struct {
	AuthorityID string
	Actor       identity.Actor
}

type InventoryAdmitter func(context.Context, string, string) (InventoryAdmission, error)

type InventoryVerifier struct {
	verifier *oidc.IDTokenVerifier
	issuer   string
	clientID string
	subjects map[string]string
}

// NewInventoryVerifier pins an issuer, an API audience, a browser OAuth client and its HTTPS key set.
// Construction is offline; keys are fetched as needed on the Access authority.
func NewInventoryVerifier(issuer, audience, clientID, jwksURL string, subjects map[string]string, roots *x509.CertPool) (*InventoryVerifier, error) {
	if !inventoryHTTPS(issuer) || !inventoryHTTPS(jwksURL) || !validText(audience, 256) || !validText(clientID, 256) ||
		audience == clientID || len(subjects) == 0 {
		return nil, ErrInvalidArgument
	}
	bindings := make(map[string]string, len(subjects))
	for subject, id := range subjects {
		if !validText(subject, 256) || !validPrincipal(identity.Principal{Kind: identity.User, SubjectID: id}) {
			return nil, ErrInvalidArgument
		}
		bindings[subject] = id
	}
	client := &http.Client{
		Transport:     &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots}},
		Timeout:       DecisionTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	keys := oidc.NewRemoteKeySet(oidc.ClientContext(context.Background(), client), jwksURL)
	return &InventoryVerifier{
		verifier: oidc.NewVerifier(issuer, keys, &oidc.Config{ClientID: audience, SupportedSigningAlgs: []string{oidc.RS256, oidc.ES256}}),
		issuer:   issuer, clientID: clientID,
		subjects: bindings,
	}, nil
}

func inventoryHTTPS(raw string) bool {
	u, err := url.Parse(raw)
	return err == nil && u.Scheme == "https" && u.Hostname() != "" && u.User == nil && u.RawQuery == "" && !u.ForceQuery && u.Fragment == ""
}

func inventoryAccessToken(raw string) bool {
	if len(raw) > MaxInventoryTokenBytes {
		return false
	}
	header, _, ok := strings.Cut(raw, ".")
	if !ok {
		return false
	}
	data, err := base64.RawURLEncoding.DecodeString(header)
	if err != nil {
		return false
	}
	var decoded struct {
		Type string `json:"typ"`
	}
	return json.Unmarshal(data, &decoded) == nil && (strings.EqualFold(decoded.Type, "at+jwt") || strings.EqualFold(decoded.Type, "application/at+jwt"))
}

func (v *InventoryVerifier) Bind(s *Store) InventoryAdmitter {
	if v == nil {
		return nil
	}
	return func(ctx context.Context, bearer, namespace string) (InventoryAdmission, error) {
		if !identity.ValidNamespace(namespace) {
			return InventoryAdmission{}, ErrInvalidArgument
		}
		if !inventoryAccessToken(bearer) {
			return InventoryAdmission{}, ErrUnauthenticated
		}
		token, err := v.verifier.Verify(ctx, bearer)
		if err != nil {
			if ctx.Err() != nil {
				return InventoryAdmission{}, ctx.Err()
			}
			return InventoryAdmission{}, ErrUnauthenticated
		}
		var claims struct {
			ClientID string `json:"client_id"`
		}
		// Require the exact issuer even for providers with library issuer aliases.
		if token.Issuer != v.issuer || token.Claims(&claims) != nil || claims.ClientID != v.clientID {
			return InventoryAdmission{}, ErrUnauthenticated
		}
		id, ok := v.subjects[token.Subject]
		if !ok {
			return InventoryAdmission{}, ErrPermissionDenied
		}
		principal := identity.Principal{Kind: identity.User, SubjectID: id}
		err = s.backend.Read(ctx, func(r Reader) error {
			state, err := r.Principal(ctx, principal)
			if errors.Is(err, ErrNotFound) || err == nil && !state.Enabled {
				return ErrPermissionDenied
			}
			if err != nil {
				return err
			}
			role, err := namespaceRole(ctx, r, namespace, principal)
			if err == nil && role != Operator {
				return ErrPermissionDenied
			}
			return err
		})
		if err != nil {
			return InventoryAdmission{}, err
		}
		return InventoryAdmission{AuthorityID: s.AuthorityID(), Actor: identity.Actor{Principal: principal, Namespace: namespace}}, nil
	}
}
