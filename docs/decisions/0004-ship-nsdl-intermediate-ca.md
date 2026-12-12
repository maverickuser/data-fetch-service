# 0004 — Ship NSDL's missing intermediate CA

Date: 2026-12-12. Status: accepted.

## Context

`www.indiabondinfo.nsdl.com` renewed its certificate on 2026-11-23 (leaf valid until 2027-06-09). Since then its TLS handshake sends only the leaf certificate and omits the issuing intermediate, `GeoTrust G5 TLS RSA4096 SHA384 2022 CA1`. That intermediate is issued by `DigiCert TLS RSA4096 Root G5`, which is in the Mozilla and common system root stores.

Clients that do not fetch missing intermediates through the certificate's AIA URL cannot build a chain. Two of those clients matter here:

- curl on the Ubuntu runner, so the release preflight's NSDL check fails with exit 60 and blocks `plan` and `apply`.
- Go's `crypto/tls`, so every NSDL request from the Pull Lambda would fail verification.

On 2026-12-12, OpenSSL against the Mozilla bundle returned code 21 ("unable to verify the first certificate"), and code 0 with the intermediate added. BSE serves a complete chain and is unaffected.

## Decision

The owner chose to ship the public intermediate with the service and keep verification strict. Certificate verification is never disabled, and nothing beyond the system roots plus this one certificate is trusted.

- The intermediate is committed as `internal/acquisition/certs/geotrust-g5-tls-rsa4096-sha384-2022-ca1.pem` and embedded in the Pull Lambda with `go:embed`.
  - Source: `http://cacerts.digicert.com/GeoTrustG5TLSRSA4096SHA3842022CA1.crt`.
  - Valid from 2022-05-26 until 2032-05-25.
  - SHA-256 of the DER certificate: `0030c68c53fc05237fcc7ab6017d81febba06315526c57f7e72907c87b982b61`.
  - A unit test pins the certificate's subject, issuer and expiry, its DER SHA-256, and the SHA-256 of the PEM file, so any change to the file fails `make test-unit`.
- `acquisition.GuardedClient` sets `RootCAs` to a copy of `x509.SystemCertPool()` plus the embedded intermediate. `MinVersion`, the dial and redirect guards, and the disabled proxy are unchanged.
  - The intermediate is added as an extra trust anchor. It is a public DigiCert CA that already chains to a trusted root, so this does not widen trust in practice.
  - The extra anchor has no effect once NSDL serves its full chain.
- **Fail closed.** If the system pool cannot be loaded, `GuardedClient` returns an error and the Pull Lambda fails its cold start.
  - It does not fall back to Go's default behaviour or to the intermediate alone.
  - A malformed embedded bundle is also an error.
  - On Linux, Go treats a missing CA bundle as an empty pool, not an error. In that case only the intermediate would be trusted, so BSE would fail TLS just as it would without this change.
- **Runtime.** The `provided.al2023` runtime has a system CA bundle (`/etc/pki/tls/certs/ca-bundle.crt`, from the `ca-certificates` package), which Go reads.
  - The first production deployment on 2026-10-11 fetched a BSE file and called S3 and SQS over TLS using these system roots.
  - `golang.org/x/crypto/x509roots/fallback` is not used, and this change adds no dependency.
- **Release preflight.** The NSDL check in `.github/workflows/release.yml` passes `--cacert` with a bundle it builds in the step: the runner's `/etc/ssl/certs/ca-certificates.crt` followed by the committed PEM. The BSE check keeps the default store. `make check-workflows` asserts both.
  - The release `gates` job runs the unit tests, including the pin, on the same commit before the preflight.

No other workflow or script calls NSDL directly. The smoke runner calls only this service's API.

## Consequences

- **Remove** the PEM, the `RootCAs` wiring and the workflow bundle once NSDL serves its full chain. Check with `openssl s_client -connect www.indiabondinfo.nsdl.com:443 -servername www.indiabondinfo.nsdl.com -showcerts`: the server should send two certificates, and verification should return code 0 against the system store alone.
- **Replace** the file before 2032-05-25 if NSDL still omits the intermediate, or sooner if NSDL moves to a different issuing CA.
  - A different CA shows up as `SOURCE_TRANSPORT` failures and a failing preflight.
  - Download the new intermediate from the CA's AIA URL and verify it chains to a root in the system store.
  - Update the file and both pins in `internal/acquisition/trust_test.go`, this record, and the workflow path if the file name changes.
- If DigiCert revokes or distrusts this intermediate, it stays trusted here until the file is removed.
