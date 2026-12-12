package acquisition

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"
	"time"
)

// Pins from decision 0004. Changing the committed PEM in any way must fail this test.
const (
	nsdlIntermediateDERSHA256  = "0030c68c53fc05237fcc7ab6017d81febba06315526c57f7e72907c87b982b61"
	nsdlIntermediateFileSHA256 = "280e5774f3bdcd7cea20beb90c121363b4ea58b3996d591e778c7e2eb5c8328e"
)

func TestEmbeddedSourceIntermediateIsPinned(t *testing.T) {
	fileSum := sha256.Sum256([]byte(sourceIntermediatesPEM))
	if got := hex.EncodeToString(fileSum[:]); got != nsdlIntermediateFileSHA256 {
		t.Fatalf("embedded PEM file SHA-256 %s, want %s", got, nsdlIntermediateFileSHA256)
	}
	certificates, err := parseCertificates(sourceIntermediatesPEM)
	if err != nil {
		t.Fatal(err)
	}
	if len(certificates) != 1 {
		t.Fatalf("embedded bundle has %d certificates, want 1", len(certificates))
	}
	intermediate := certificates[0]
	derSum := sha256.Sum256(intermediate.Raw)
	if got := hex.EncodeToString(derSum[:]); got != nsdlIntermediateDERSHA256 {
		t.Fatalf("intermediate DER SHA-256 %s, want %s", got, nsdlIntermediateDERSHA256)
	}
	if intermediate.Subject.CommonName != "GeoTrust G5 TLS RSA4096 SHA384 2022 CA1" || intermediate.Issuer.CommonName != "DigiCert TLS RSA4096 Root G5" {
		t.Fatalf("subject %q issuer %q", intermediate.Subject, intermediate.Issuer)
	}
	if !intermediate.IsCA || !intermediate.NotAfter.Equal(time.Date(2032, 5, 25, 23, 59, 59, 0, time.UTC)) {
		t.Fatalf("CA %v, not after %v", intermediate.IsCA, intermediate.NotAfter)
	}
}

func TestGuardedClientTrustsSystemRootsPlusSourceIntermediate(t *testing.T) {
	client, err := GuardedClient(resolverStub{}, &dialerStub{})
	if err != nil {
		t.Fatal(err)
	}
	config := client.Transport.(*http.Transport).TLSClientConfig
	if config.InsecureSkipVerify || config.MinVersion != tls.VersionTLS12 || config.RootCAs == nil {
		t.Fatalf("unsafe TLS config: skip=%v min=%x roots=%v", config.InsecureSkipVerify, config.MinVersion, config.RootCAs != nil)
	}
	want, err := x509.SystemCertPool()
	if err != nil {
		t.Fatal(err)
	}
	certificates, err := parseCertificates(sourceIntermediatesPEM)
	if err != nil {
		t.Fatal(err)
	}
	if want.Equal(config.RootCAs) {
		t.Fatal("client pool lacks the source intermediate")
	}
	want.AddCert(certificates[0])
	if !want.Equal(config.RootCAs) {
		t.Fatal("client pool is not exactly the system roots plus the source intermediate")
	}
}

func TestSourceRootCAsFailsClosed(t *testing.T) {
	failure := errors.New("no system roots")
	if pool, err := sourceRootCAs(func() (*x509.CertPool, error) { return nil, failure }, sourceIntermediatesPEM); !errors.Is(err, failure) || pool != nil {
		t.Fatal(pool, err)
	}
	keyBlock := string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: []byte{1}}))
	badDER := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte{1, 2, 3}}))
	for name, bundle := range map[string]string{
		"empty":          "",
		"not PEM":        "not a certificate",
		"key block":      sourceIntermediatesPEM + keyBlock,
		"unparsable DER": badDER,
		"trailing data":  sourceIntermediatesPEM + "garbage",
	} {
		if pool, err := sourceRootCAs(func() (*x509.CertPool, error) { return x509.NewCertPool(), nil }, bundle); err == nil || pool != nil {
			t.Fatal(name, pool, err)
		}
	}
}

// testCA is a generated certificate and its key.
type testCA struct {
	certificate *x509.Certificate
	der         []byte
	key         *ecdsa.PrivateKey
}

func issue(t *testing.T, template *x509.Certificate, parent *testCA) testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	template.NotBefore, template.NotAfter = now.Add(-time.Hour), now.Add(time.Hour)
	signer, signerKey := template, key
	if parent != nil {
		signer, signerKey = parent.certificate, parent.key
	}
	der, err := x509.CreateCertificate(rand.Reader, template, signer, &key.PublicKey, signerKey)
	if err != nil {
		t.Fatal(err)
	}
	certificate, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return testCA{certificate: certificate, der: der, key: key}
}

// fixedDialer sends every guarded dial to one local listener after the guard approved the public answer.
type fixedDialer struct{ address string }

func (d fixedDialer) DialContext(ctx context.Context, network, _ string) (net.Conn, error) {
	return (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, network, d.address)
}

// TestGuardedClientCompletesLeafOnlyChainWithBundledIntermediate reproduces NSDL's handshake: the server
// sends only its leaf, so verification succeeds only when the client pool holds the intermediate.
func TestGuardedClientCompletesLeafOnlyChainWithBundledIntermediate(t *testing.T) {
	ca := issue(t, &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "Test Root"}, IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}, nil)
	intermediate := issue(t, &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "Test Intermediate"}, IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}, &ca)
	leaf := issue(t, &x509.Certificate{SerialNumber: big.NewInt(3), Subject: pkix.Name{CommonName: "source.example"}, DNSNames: []string{"source.example"}, KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}, &intermediate)

	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	server.Config.ErrorLog = log.New(io.Discard, "", 0) // the root-only client's rejected handshake is expected
	server.TLS = &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{{Certificate: [][]byte{leaf.der}, PrivateKey: leaf.key}}}
	server.StartTLS()
	defer server.Close()

	rootOnly := func() (*x509.CertPool, error) {
		pool := x509.NewCertPool()
		pool.AddCert(ca.certificate)
		return pool, nil
	}
	intermediatePEM := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: intermediate.der}))
	resolver := resolverStub{addresses: []netip.Addr{netip.MustParseAddr("8.8.8.8")}}
	get := func(extra ...string) error {
		roots, err := sourceRootCAs(rootOnly, extra...)
		if err != nil {
			t.Fatal(err)
		}
		client := guardedClient(resolver, fixedDialer{address: server.Listener.Addr().String()}, roots)
		defer client.CloseIdleConnections()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://source.example/isins", nil)
		if err != nil {
			t.Fatal(err)
		}
		response, err := client.Do(request)
		if err != nil {
			return err
		}
		defer func() { _ = response.Body.Close() }()
		if response.StatusCode != http.StatusOK {
			t.Fatalf("status %d", response.StatusCode)
		}
		return nil
	}

	var unknown x509.UnknownAuthorityError
	if err := get(); !errors.As(err, &unknown) {
		t.Fatalf("root-only client: want unknown authority, got %v", err)
	}
	if err := get(intermediatePEM); err != nil {
		t.Fatalf("root plus intermediate: %v", err)
	}
}
