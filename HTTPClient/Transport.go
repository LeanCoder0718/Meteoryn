package httpclient

import (
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"time"

	parametros "RABBIT/HTTPClient/Parametros"
)

// ============================================================
// TRANSPORTE — FACTORY DE CLIENTES net/http
// ============================================================
//
// newHTTPClient construye un *http.Client + *http.Transport por
// sesión. Cada Session es dueña de su transporte: sus conexiones
// keep-alive, su pool de sockets y su cookie jar quedan aislados
// del resto de sesiones (necesario para >1000 workers con proxies
// y sticky sessions distintos).
//
// El proxy se configura vía http.ProxyURL: net/http soporta
// esquemas "http", "https" y "socks5"/"socks5h" de forma nativa.

// newHTTPClient crea el cliente HTTP de una sesión.
//
//   - proxy == nil → conexión directa.
//   - mode == ConnFresh → DisableKeepAlives: cada request abre una
//     conexión TCP+TLS nueva (rotación de IP por conexión en gateways
//     residenciales sin sticky).
//   - jar se asigna a client.Jar: net/http gestiona Cookie/Set-Cookie
//     y redirects de forma automática.
func newHTTPClient(
	cfg *parametros.Config,
	proxy *Entry,
	jar *Jar,
	mode parametros.ConnectionMode,
	tlsCache tls.ClientSessionCache,
) (*http.Client, *http.Transport, error) {

	if cfg == nil {
		cfg = parametros.Default()
	}
	tcfg := cfg.Transport

	dialer := &net.Dialer{
		Timeout:   tcfg.DialTimeout,
		KeepAlive: tcfg.KeepAlive,
	}

	tlsHandshake := tcfg.TLSHandshakeTimeout
	if tlsHandshake <= 0 {
		tlsHandshake = 10 * time.Second
	}

	transport := &http.Transport{
		DialContext:            dialer.DialContext,
		MaxIdleConns:           tcfg.MaxIdleConns,
		MaxIdleConnsPerHost:    tcfg.MaxIdleConnsPerHost,
		MaxConnsPerHost:        tcfg.MaxConnsPerHost,
		IdleConnTimeout:        tcfg.IdleConnTimeout,
		TLSHandshakeTimeout:    tlsHandshake,
		ResponseHeaderTimeout:  tcfg.RequestTimeout,
		MaxResponseHeaderBytes: tcfg.MaxResponseHeaderBytes,
		DisableKeepAlives:      mode == parametros.ConnFresh || tcfg.DisableKeepAlives,
		DisableCompression:     tcfg.DisableCompression,
		ForceAttemptHTTP2:      cfg.HTTP.EnableHTTP2,
		TLSClientConfig:        tlsConfigFor(cfg, tlsCache),
	}

	// Proxy opcional.
	if proxy != nil && proxy.Host != "" {
		proxyURL, err := proxy.ProxyURL(cfg.Proxy.ProxyType)
		if err != nil {
			return nil, nil, fmt.Errorf("transport: proxy URL inválida: %w", err)
		}
		transport.Proxy = http.ProxyURL(proxyURL)
	}

	client := &http.Client{
		Transport: transport,
		Timeout:   tcfg.RequestTimeout,
		Jar:       jar,
	}

	// Redirects: FollowRedirects=false → no seguir (devolver el 3xx).
	if !cfg.Browser.FollowRedirects {
		client.CheckRedirect = func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		}
	}

	return client, transport, nil
}

// tlsConfigFor construye la config TLS según cfg.Transport.TLSVersion.
// TLSAuto/TLS12/TLS13 se mapean a MinVersion/MaxVersion. InsecureSkipVerify
// solo si está explícitamente activado.
func tlsConfigFor(cfg *parametros.Config, tlsCache tls.ClientSessionCache) *tls.Config {
	minV, maxV := tlsVersionBounds(cfg.Transport.TLSVersion)
	return &tls.Config{
		MinVersion:         minV,
		MaxVersion:         maxV,
		ClientSessionCache: tlsCache,
		InsecureSkipVerify: cfg.Transport.InsecureSkipVerify, //nolint:gosec // decisión explícita del caller
	}
}

func tlsVersionBounds(v parametros.TLSVersion) (min, max uint16) {
	switch v {
	case parametros.TLS12:
		return tls.VersionTLS12, tls.VersionTLS12
	case parametros.TLS13:
		return tls.VersionTLS13, tls.VersionTLS13
	default: // TLSAuto
		return tls.VersionTLS12, tls.VersionTLS13
	}
}
