package httpclient

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/fatih/color"
)

// ============================================================
// DEBUG — LOG DETALLADO DE PETICIONES Y RESPUESTAS
// ============================================================
//
// Se activa con cfg.Debug = true, httpclient.WithDebug(true) o
// session.SetDebug(true). Imprime por intento (incluidos reintentos)
// el request real enviado —con las cookies que el Jar inyectó vía
// client.Do— y la respuesta con sus headers, Set-Cookie y body.
//
// Formato visual heredado del stack de referencia, adaptado a
// net/http stdlib: no hay header-order garantizado ni pseudo-
// headers HTTP/2 visibles, por eso los headers se listan ordenados.

const maxDebugBodyBytes = 64 * 1024

var debugPrintMu sync.Mutex

// debugLog imprime el detalle completo de UN intento. req es la
// *http.Request ya ejecutada por el cliente: sus headers incluyen las
// cookies que el Jar añadió y los defaults del transporte.
func (s *Session) debugLog(spec *Spec, req *http.Request, result *Result, callErr error) {
	proxyDisplay := s.debugProxyString()

	var statusCode int
	var respErr error
	var resp *Response
	var elapsed time.Duration

	if result != nil {
		statusCode = result.StatusCode
		elapsed = result.Elapsed
		resp = result.Response
	}
	if callErr != nil {
		respErr = callErr
	} else if result != nil && result.Response != nil && result.Response.Err != nil {
		respErr = result.Response.Err
	}

	if s.debugJSON.Load() {
		renderDebugJSON(spec, proxyDisplay, statusCode, elapsed, respErr, req, resp, result)
		return
	}
	renderDebug(spec, proxyDisplay, statusCode, elapsed, respErr, req, resp, result)
}

// debugProxyString devuelve el proxy efectivo (con sticky aplicado)
// en formato URL. Enmascara la contraseña por seguridad.
func (s *Session) debugProxyString() string {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.proxy == nil {
		return "NO PROXY"
	}
	e := *s.proxy
	if e.User != "" {
		if token := s.stickyToken(); token != "" {
			e.User = FormatProxyUserWithSession(e.User, token)
		}
	}
	scheme := s.cfg.Proxy.ProxyType
	if scheme == "" {
		scheme = "http"
	}
	return maskProxyPassword(e.ProxyURLString(scheme))
}

// maskProxyPassword oculta la contraseña en user:pass@host para que
// el log no filtre credenciales del proxy.
func maskProxyPassword(raw string) string {
	if raw == "" {
		return raw
	}
	at := strings.LastIndex(raw, "@")
	if at < 0 {
		return raw
	}
	slash := strings.LastIndex(raw[:at], "/")
	userInfo := raw[slash+1 : at]
	colon := strings.Index(userInfo, ":")
	if colon < 0 {
		return raw
	}
	return raw[:slash+1+colon+1] + "***" + raw[at:]
}

// SetDebug activa/desactiva el log detallado en caliente.
func (s *Session) SetDebug(on bool) { s.debug.Store(on) }

// Debug indica si el log detallado está activo.
func (s *Session) Debug() bool { return s.debug.Load() }

// SetDebugJSON conmuta el formato del log detallado: true = una línea
// JSON por intento; false = render visual con color.
func (s *Session) SetDebugJSON(on bool) { s.debugJSON.Store(on) }

// DebugJSON indica si el log está en formato JSON-lines.
func (s *Session) DebugJSON() bool { return s.debugJSON.Load() }

func renderDebug(
	spec *Spec,
	proxyDisplay string,
	statusCode int,
	elapsed time.Duration,
	respErr error,
	req *http.Request,
	resp *Response,
	result *Result,
) {
	debugPrintMu.Lock()
	defer debugPrintMu.Unlock()

	dateStr := time.Now().Format("2006-01-02 15:04:05")

	method := "GET"
	targetURL := ""
	if spec != nil {
		if spec.Method != "" {
			method = strings.ToUpper(spec.Method)
		}
		targetURL = spec.URL
	}
	if targetURL == "" && req != nil && req.URL != nil {
		targetURL = req.URL.String()
	}
	if strings.TrimSpace(proxyDisplay) == "" {
		proxyDisplay = "NO PROXY"
	}

	// 1. [fecha] METHOD → https://... (cyan)
	cCyan := color.New(color.FgCyan, color.Bold)
	_, _ = cCyan.Printf("[%s] %s →  %s\n", dateStr, method, targetURL)

	// 2. [fecha] PROXY → ... [status] (ms)
	_, _ = fmt.Fprintf(color.Output, "[%s] PROXY → %s ", dateStr, proxyDisplay)
	if respErr != nil {
		color.New(color.FgRed, color.Bold).Printf("[ERROR: %v]\n", respErr)
	} else if statusCode > 0 {
		var c *color.Color
		switch {
		case statusCode >= 200 && statusCode < 300:
			c = color.New(color.FgGreen, color.Bold)
		case statusCode >= 300 && statusCode < 400:
			c = color.New(color.FgYellow, color.Bold)
		default:
			c = color.New(color.FgRed, color.Bold)
		}
		if elapsed > 0 {
			c.Printf("[%d] · %dms\n", statusCode, elapsed.Milliseconds())
		} else {
			c.Printf("[%d]\n", statusCode)
		}
	} else {
		color.New(color.FgHiBlack).Println("[NO STATUS]")
	}
	_, _ = fmt.Fprintln(color.Output)

	// 3. [Send Headers] (azul) — headers reales post-client.Do:
	//    incluyen Cookie inyectada por el Jar y defaults del transporte.
	cBlueBold := color.New(color.FgHiBlue, color.Bold)
	cBlue := color.New(color.FgHiBlue)
	_, _ = cBlueBold.Println("[Send Headers]")

	var sendCookies []string
	if req != nil && req.Header != nil {
		var keys []string
		maxKeyLen := len("Content-Length")
		hasHost := false
		hasContentLength := false
		for k := range req.Header {
			lk := strings.ToLower(k)
			if lk == "cookie" {
				sendCookies = append(sendCookies, req.Header[k]...)
				continue
			}
			if lk == "host" {
				hasHost = true
			}
			if lk == "content-length" {
				hasContentLength = true
			}
			keys = append(keys, k)
			if len(k) > maxKeyLen {
				maxKeyLen = len(k)
			}
		}
		sort.Strings(keys)

		// Host y Content-Length viajan fuera de Header en net/http.
		hostVal := req.Host
		if hostVal == "" && req.URL != nil {
			hostVal = req.URL.Host
		}
		if !hasHost && hostVal != "" {
			_, _ = cBlue.Printf("Host:%s%s\n", strings.Repeat(" ", maxKeyLen-len("Host")+1), hostVal)
		}
		if !hasContentLength && req.ContentLength > 0 {
			_, _ = cBlue.Printf("Content-Length:%s%d\n", strings.Repeat(" ", maxKeyLen-len("Content-Length")+1), req.ContentLength)
		}
		for _, k := range keys {
			val := strings.Join(req.Header[k], ", ")
			_, _ = cBlue.Printf("%s:%s%s\n", k, strings.Repeat(" ", maxKeyLen-len(k)+1), val)
		}
	}
	_, _ = fmt.Fprintln(color.Output)

	// 4. [Send Cookies] (amarillo)
	color.New(color.FgYellow, color.Bold).Println("[Send Cookies]")
	if len(sendCookies) > 0 {
		color.New(color.FgYellow).Println(strings.Join(sendCookies, "; "))
	}
	_, _ = fmt.Fprintln(color.Output)

	// 5. [BODY] (naranja)
	_, _ = fmt.Fprint(color.Output, "\033[38;5;208;1m[BODY]\033[0m\n")
	if spec != nil && len(spec.Body) > 0 {
		body := spec.Body
		truncated := false
		if len(body) > maxDebugBodyBytes {
			body = body[:maxDebugBodyBytes]
			truncated = true
		}
		_, _ = fmt.Fprintf(color.Output, "\033[38;5;208m%s\033[0m\n", string(body))
		if truncated {
			_, _ = fmt.Fprintf(color.Output, "\033[38;5;208m... (truncado a %d bytes)\033[0m\n", maxDebugBodyBytes)
		}
	}
	_, _ = fmt.Fprintln(color.Output)

	// 6. [RESPONSE]
	color.New(color.FgHiWhite, color.Bold).Println("[RESPONSE]")

	cYellowBold := color.New(color.FgYellow, color.Bold)
	cYellow := color.New(color.FgYellow)
	cGreenBold := color.New(color.FgHiGreen, color.Bold)
	cGreen := color.New(color.FgHiGreen)
	cRed := color.New(color.FgRed)

	// Headers recibidos (azul) + Set-Cookie aparte.
	color.New(color.FgHiBlue, color.Bold).Println("[Headers Recivied]")
	var recvCookies []string
	var recvHeader http.Header
	if resp != nil {
		recvHeader = resp.Headers
	} else if result != nil {
		recvHeader = result.Header
	}
	if len(recvHeader) > 0 {
		keys := make([]string, 0, len(recvHeader))
		for k := range recvHeader {
			if strings.EqualFold(k, "Set-Cookie") {
				recvCookies = append(recvCookies, recvHeader.Values(k)...)
				continue
			}
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			for _, v := range recvHeader[k] {
				_, _ = cBlue.Printf("%s: %s\n", k, v)
			}
		}
	}
	_, _ = fmt.Fprintln(color.Output)

	// Cookies recibidas (amarillo).
	_, _ = cYellowBold.Println("[Cookies Recivied]")
	if len(recvCookies) > 0 {
		for _, ck := range recvCookies {
			_, _ = cYellow.Println(ck)
		}
	}
	_, _ = fmt.Fprintln(color.Output)

	// Body de respuesta (verde).
	_, _ = cGreenBold.Println("[Body]")
	body := responseBodyForDebug(resp, result)
	if len(body) > 0 {
		if len(body) > maxDebugBodyBytes {
			_, _ = cGreen.Printf("%s\n... (truncado a %d bytes)\n", string(body[:maxDebugBodyBytes]), maxDebugBodyBytes)
		} else {
			_, _ = cGreen.Println(string(body))
		}
	} else if respErr != nil {
		_, _ = cRed.Printf("Error: %v\n", respErr)
	}

	_, _ = fmt.Fprintln(color.Output)
	_, _ = color.New(color.FgHiBlack).Println("────────────────────────────────────────────────────────────────")
	_, _ = fmt.Fprintln(color.Output)
}

// renderDebugJSON emite UNA línea JSON por intento con los mismos
// datos del render visual pero en formato parseable (mismo pipeline
// de redacción de secrets). Pensado para `| jq` o ingesta a archivo.
func renderDebugJSON(
	spec *Spec,
	proxyDisplay string,
	statusCode int,
	elapsed time.Duration,
	respErr error,
	req *http.Request,
	resp *Response,
	result *Result,
) {
	debugPrintMu.Lock()
	defer debugPrintMu.Unlock()

	method := "GET"
	targetURL := ""
	if spec != nil {
		if spec.Method != "" {
			method = strings.ToUpper(spec.Method)
		}
		targetURL = spec.URL
	}
	if targetURL == "" && req != nil && req.URL != nil {
		targetURL = req.URL.String()
	}

	entry := map[string]any{
		"ts":     time.Now().UTC().Format(time.RFC3339Nano),
		"method": method,
		"url":    targetURL,
		"proxy":  proxyDisplay,
		"status": statusCode,
		"ms":     elapsed.Milliseconds(),
	}
	if respErr != nil {
		entry["error"] = respErr.Error()
	}

	// Headers de request (Cookie aparte).
	if req != nil {
		hdrs := map[string]string{}
		var cookies []string
		for k, vs := range req.Header {
			if strings.EqualFold(k, "cookie") {
				cookies = append(cookies, vs...)
				continue
			}
			hdrs[k] = strings.Join(vs, ", ")
		}
		if len(hdrs) > 0 {
			entry["req_headers"] = hdrs
		}
		if len(cookies) > 0 {
			entry["req_cookies"] = cookies
		}
	}

	// Body de request.
	if spec != nil && len(spec.Body) > 0 {
		body := spec.Body
		truncated := false
		if len(body) > maxDebugBodyBytes {
			body = body[:maxDebugBodyBytes]
			truncated = true
		}
		entry["req_body"] = string(body)
		if truncated {
			entry["req_body_truncated"] = true
		}
	}

	// Headers de respuesta.
	var recvHeader http.Header
	if resp != nil {
		recvHeader = resp.Headers
	} else if result != nil {
		recvHeader = result.Header
	}
	if len(recvHeader) > 0 {
		hdrs := map[string][]string{}
		var cookies []string
		for k, vs := range recvHeader {
			if strings.EqualFold(k, "set-cookie") {
				cookies = append(cookies, vs...)
				continue
			}
			hdrs[k] = vs
		}
		if len(hdrs) > 0 {
			entry["resp_headers"] = hdrs
		}
		if len(cookies) > 0 {
			entry["resp_cookies"] = cookies
		}
	}

	// Body de respuesta.
	if body := responseBodyForDebug(resp, result); len(body) > 0 {
		truncated := false
		if len(body) > maxDebugBodyBytes {
			body = body[:maxDebugBodyBytes]
			truncated = true
		}
		entry["resp_body"] = string(body)
		if truncated {
			entry["resp_body_truncated"] = true
		}
	}

	if data, err := json.Marshal(entry); err == nil {
		_, _ = fmt.Fprintln(color.Output, string(data))
	}
}

// responseBodyForDebug devuelve el body en texto plano. Si el content-
// encoding no fue resuelto por el transporte, intenta decomprimir una
// copia sin tocar el buffer pooled del Result.
func responseBodyForDebug(resp *Response, result *Result) []byte {
	var raw []byte
	if resp != nil && len(resp.BodyBytes) > 0 {
		raw = resp.BodyBytes
	} else if result != nil {
		raw = result.Body
	}
	if len(raw) == 0 {
		return nil
	}

	// El transporte ya descomprime gzip cuando él mismo pidió la
	// codificación; DecompressIfNeeded cubre el caso residual.
	// Se construye una Response nueva (no se copia: contiene sync.Once)
	// con el body duplicado para no tocar el buffer pooled del Result.
	if resp != nil && resp.ContentEncoding() != "" {
		clone := &Response{
			Headers:   resp.Headers,
			BodyBytes: append([]byte(nil), resp.BodyBytes...),
		}
		if err := clone.DecompressIfNeeded(); err == nil {
			return clone.BodyBytes
		}
	}
	return raw
}
