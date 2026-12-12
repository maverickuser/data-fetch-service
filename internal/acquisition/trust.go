package acquisition

import (
	"bytes"
	"crypto/x509"
	_ "embed"
	"encoding/pem"
	"errors"
	"fmt"
)

// sourceIntermediatesPEM is the public GeoTrust G5 intermediate that NSDL omits from its TLS
// handshake. Its SHA-256 is pinned by a unit test; see decision 0004 for when to update or remove it.
//
//go:embed certs/geotrust-g5-tls-rsa4096-sha384-2022-ca1.pem
var sourceIntermediatesPEM string

// sourceRootCAs returns the pool loaded by system plus every certificate in the extra PEM bundles.
// It fails closed: a system-pool error, a bundle without certificates, a non-certificate block,
// an unparsable certificate, or trailing data returns an error and no pool, so a damaged bundle
// never silently changes which certificates are trusted.
func sourceRootCAs(system func() (*x509.CertPool, error), extra ...string) (*x509.CertPool, error) {
	pool, err := system()
	if err != nil {
		return nil, fmt.Errorf("load system certificate pool: %w", err)
	}
	for _, bundle := range extra {
		certificates, err := parseCertificates(bundle)
		if err != nil {
			return nil, err
		}
		for _, certificate := range certificates {
			pool.AddCert(certificate)
		}
	}
	return pool, nil
}

// parseCertificates decodes a PEM bundle that must contain only CERTIFICATE blocks, at least one.
func parseCertificates(bundle string) ([]*x509.Certificate, error) {
	var certificates []*x509.Certificate
	rest := []byte(bundle)
	for {
		block, remaining := pem.Decode(rest)
		if block == nil {
			break
		}
		if block.Type != "CERTIFICATE" {
			return nil, fmt.Errorf("certificate bundle has unexpected PEM block %q", block.Type)
		}
		certificate, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("parse bundled certificate: %w", err)
		}
		certificates = append(certificates, certificate)
		rest = remaining
	}
	if len(certificates) == 0 || len(bytes.TrimSpace(rest)) != 0 {
		return nil, errors.New("certificate bundle must contain only PEM certificates")
	}
	return certificates, nil
}
