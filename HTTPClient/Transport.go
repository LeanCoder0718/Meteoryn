package httpclient

import (
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"time"

	parametros "github.com/LeanCoder0718/Meteoryn/HTTPClient/Parametros"
)

// ============================================================
// TRANSPORTE â€” FACTORY DE CLIENTES net/http
// ============================================================
//
// newHTTPClient construye un *http.Client + *http.Transport por
// sesiÃ³n. Cada Session es dueÃ±a de su transporte: sus conexiones
// keep-alive, su pool de sockets y su cookie jar quedan aislados
// del resto de sesiones (necesario para >1000 workers con proxies
// y sticky sessions distintos).
//
// El proxy se configura vÃ­a http.ProxyURL: net/http soporta
// esquemas "http", "https" y "socks5"/"socks5h" de forma nativa.

// newHTTPClient crea el cliente HTTP de una sesiÃ³n.
//
//   - proxy == nil â†’ conexiÃ³n directa.
//   - mode == ConnFresh â†’ DisableKeepAlives: cada request abre una
//     conexiÃ³n TCP+TLS nueva (rotaciÃ³n de IP por conexiÃ³n en gateways
//     residenciales sin sticky).
//   - jar se asigna a client.Jar: net/http gestiona Cookie/Set-Cookie
//     y redirects de forma automÃ¡tica.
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
			return nil, nil, fmt.Errorf("transport: proxy URL invÃ¡lida: %w", err)
		}
		transport.Proxy = http.ProxyURL(proxyURL)
	}

	client := &http.Client{
		Transport: transport,
		Timeout:   tcfg.RequestTimeout,
		Jar:       jar,
	}

	// Redirects: respeta Spec.FollowRedirects si viene en ctx; en caso contrario usa cfg.Browser.FollowRedirects.
	defaultFollow := cfg.Browser.FollowRedirects
	const maxRedirects = 10
	client.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		follow := defaultFollow
		if req != nil {
			if override, ok := followRedirectsFromContext(req.Context()); ok {
				follow = override
			}
		}
		if !follow {
			return http.ErrUseLastResponse
		}
		if len(via) >= maxRedirects {
			return fmt.Errorf("transport: máximo de redirects excedido (%d)", maxRedirects)
		}
		return nil
	}

	return client, transport, nil
}

// tlsConfigFor construye la config TLS segÃºn cfg.Transport.TLSVersion.
// TLSAuto/TLS12/TLS13 se mapean a MinVersion/MaxVersion. InsecureSkipVerify
// solo si estÃ¡ explÃ­citamente activado.
func tlsConfigFor(cfg *parametros.Config, tlsCache tls.ClientSessionCache) *tls.Config {
	minV, maxV := tlsVersionBounds(cfg.Transport.TLSVersion)
	return &tls.Config{
		MinVersion:         minV,
		MaxVersion:         maxV,
		ClientSessionCache: tlsCache,
		InsecureSkipVerify: cfg.Transport.InsecureSkipVerify, //nolint:gosec // decisiÃ³n explÃ­cita del caller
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
