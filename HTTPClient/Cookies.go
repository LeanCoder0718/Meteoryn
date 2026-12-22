package httpclient

import (
	"net/url"
	"strings"
)

// JA4Fingerprint representa un fingerprint JA4 (TLS ClientHello).
type JA4Fingerprint struct {
	Version      string // t13, t12
	ClientHello  string // d = SNI domain, i = IP/no-SNI
	CipherSuites string // hex concatenado o hash
	Extensions   string // ext hashes
	ALPN         string // h2, http/1.1
	Raw          string // fingerprint completo
}

// JA4HFingerprint representa fingerprint JA4H (HTTP/2 + TLS fusion).
type JA4HFingerprint struct {
	Protocol     string // h2, h2c, h3
	SettingsHash string // hash de SETTINGS frame
	PseudoOrder  string // orden de pseudo-headers
	HeaderOrder  string // orden de headers
	PriorityHash string // hash de priority tree
	Raw          string // fingerprint completo
}

// RootDomain reduce un host a su dominio "raíz" de dos niveles.
// "accounts.netflix.com" -> "netflix.com"
// "netflix.com"          -> "netflix.com"
//
// ÚNICA implementación en todo el proyecto. Antes existían dos copias
// (una en Client.go para cookies, otra en RateLimiter.go para throttling)
// que podían desincronizarse silenciosamente. Ahora cookies, proxy y
// rate-limiting usan esta misma función: Single Source of Truth.
func RootDomain(host string) string {
	host = strings.ToLower(strings.TrimSpace(host))
	host = strings.TrimSuffix(host, ".")
	parts := strings.Split(host, ".")
	if len(parts) >= 2 {
		return parts[len(parts)-2] + "." + parts[len(parts)-1]
	}
	return host
}

// RootDomainFromURL extrae el host de una URL cruda y aplica RootDomain.
// Retorna "" si la URL es inválida, permitiendo a los llamadores decidir
// si eso es un error fatal (Fail Fast) o un caso ignorable.
func RootDomainFromURL(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return ""
	}
	return RootDomain(u.Hostname())
}
