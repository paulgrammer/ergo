package nebula

import (
	"crypto/ecdh"
	"crypto/ed25519"
	"crypto/rand"
	"fmt"
	"net/netip"
	"time"

	"github.com/slackhq/nebula/cert"
)

// The helpers below mint a Nebula PKI the same way nebula-cert does by default
// (Ed25519 CA signing keys, X25519 host keys, v2 certificates). They exist for
// tests, examples and tools that enroll nodes; in production the CA key
// belongs somewhere safer than a node.

// NewCA creates a self-signed CA allowed to sign hosts within networks, valid
// for ttl. It returns the certificate and the signing key, both PEM.
func NewCA(name string, networks []netip.Prefix, ttl time.Duration) (certPEM, keyPEM []byte, err error) {
	now := time.Now()
	return newCA(name, networks, now, now.Add(ttl))
}

// newCA is NewCA valid over a given period.
func newCA(name string, networks []netip.Prefix, notBefore, notAfter time.Time) (certPEM, keyPEM []byte, err error) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, nil, fmt.Errorf("nebula: generate ca key: %w", err)
	}
	masked := make([]netip.Prefix, len(networks))
	for i, n := range networks {
		masked[i] = n.Masked()
	}
	tbs := &cert.TBSCertificate{
		Version:   cert.Version2,
		Name:      name,
		Networks:  masked,
		NotBefore: notBefore,
		NotAfter:  notAfter,
		PublicKey: pub,
		IsCA:      true,
		Curve:     cert.Curve_CURVE25519,
	}
	c, err := tbs.Sign(nil, cert.Curve_CURVE25519, priv)
	if err != nil {
		return nil, nil, fmt.Errorf("nebula: self-sign ca: %w", err)
	}
	certPEM, err = c.MarshalPEM()
	if err != nil {
		return nil, nil, fmt.Errorf("nebula: marshal ca: %w", err)
	}
	return certPEM, cert.MarshalSigningPrivateKeyToPEM(cert.Curve_CURVE25519, priv), nil
}

// SignHost creates a host keypair and a certificate for name at the Nebula
// address addr (e.g. 100.64.0.2/24) with the given firewall groups, signed by
// the CA. The certificate cannot outlive the CA. It returns the certificate
// and the host private key, both PEM.
func SignHost(caCertPEM, caKeyPEM []byte, name string, addr netip.Prefix, groups []string, ttl time.Duration) (certPEM, keyPEM []byte, err error) {
	pub, priv, err := NewHostKey()
	if err != nil {
		return nil, nil, err
	}
	certPEM, err = SignPublicKey(caCertPEM, caKeyPEM, name, addr, groups, pub, ttl)
	if err != nil {
		return nil, nil, err
	}
	return certPEM, cert.MarshalPrivateKeyToPEM(cert.Curve_CURVE25519, priv), nil
}

// NewHostKey generates an X25519 host keypair (raw bytes).
func NewHostKey() (pub, priv []byte, err error) {
	key, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		return nil, nil, fmt.Errorf("nebula: generate host key: %w", err)
	}
	return key.PublicKey().Bytes(), key.Bytes(), nil
}

// SignPublicKey signs a host certificate for an existing public key, the way a
// CA signs a CSR: the private key stays with the host. The certificate cannot
// outlive the CA.
func SignPublicKey(caCertPEM, caKeyPEM []byte, name string, addr netip.Prefix, groups []string, pub []byte, ttl time.Duration) ([]byte, error) {
	c, err := signPublicKey(caCertPEM, caKeyPEM, name, addr, groups, nil, pub, ttl)
	if err != nil {
		return nil, err
	}
	certPEM, err := c.MarshalPEM()
	if err != nil {
		return nil, fmt.Errorf("nebula: marshal %q: %w", name, err)
	}
	return certPEM, nil
}

func signPublicKey(caCertPEM, caKeyPEM []byte, name string, addr netip.Prefix, groups []string, unsafe []netip.Prefix, pub []byte, ttl time.Duration) (cert.Certificate, error) {
	ca, _, err := cert.UnmarshalCertificateFromPEM(caCertPEM)
	if err != nil {
		return nil, fmt.Errorf("nebula: parse ca: %w", err)
	}
	caKey, _, curve, err := cert.UnmarshalSigningPrivateKeyFromPEM(caKeyPEM)
	if err != nil {
		return nil, fmt.Errorf("nebula: parse ca key: %w", err)
	}
	if len(pub) != 32 {
		return nil, fmt.Errorf("nebula: public key for %q is %d bytes, want 32 (X25519)", name, len(pub))
	}

	now := time.Now()
	notAfter := now.Add(ttl)
	if notAfter.After(ca.NotAfter()) {
		notAfter = ca.NotAfter()
	}
	tbs := &cert.TBSCertificate{
		Version:  cert.Version2,
		Name:     name,
		Networks: []netip.Prefix{addr},
		Groups:   groups,
		// UnsafeNetworks are the non-Nebula networks this host is a gateway
		// for (Nebula's unsafe_routes).
		UnsafeNetworks: unsafe,
		NotBefore:      now,
		NotAfter:       notAfter,
		PublicKey:      pub,
		Curve:          curve,
	}
	c, err := tbs.Sign(ca, curve, caKey)
	if err != nil {
		return nil, fmt.Errorf("nebula: sign %q: %w", name, err)
	}
	return c, nil
}
