package httpclient

import (
	"bytes"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	parametros "github.com/LeanCoder0718/Meteoryn/HTTPClient/Parametros"
)

// ============================================================
// BUILDER â€” PETICIONES BASADAS EN LAYOUT
// ============================================================
//
// Builder convierte un Spec en *http.Request aplicando el Layout
// correspondiente al RequestKind (document/XHR/navigate) dentro de
// una familia de navegador (Chrome/Firefox). El orden y conjunto de
// cabeceras queda centralizado en Parametros/Layaout.go.
//
// Slots gestionados por net/http y por lo tanto ignorados aquÃ­:
//   - pseudo-headers HTTP/2 (:method, :authority, :scheme, :path)
//   - "cookie"        â†’ lo gestiona http.Client.Jar
//   - "accept-encoding" â†’ lo gestiona http.Transport (y descomprime)
//   - "content-length", "host", "connection", "transfer-encoding"
//
// NOTA: net/http no garantiza orden de inserciÃ³n de headers en el
// wire (HTTP/1.1 los ordena; HTTP/2 usa su propio orden), por lo que
// el "header order" exacto de navegador no es reproducible con stdlib.
// El Builder garantiza el CONJUNTO correcto de headers por contexto.

// Identity describe la identidad de navegador de la sesiÃ³n:
// User-Agent, idioma y client hints (sec-ch-ua*).
type Identity struct {
	UserAgent      string
	AcceptLanguage string
	Platform       string // "Windows", "macOS", "Linux", "Android"...
	SecChUA        string // valor completo de sec-ch-ua, ej: `"Chromium";v="120", "Google Chrome";v="120"`
	SecChUAMobile  string // "?0" o "?1"
	SecGPC         bool   // enviar sec-gpc: 1
}

// DefaultIdentity devuelve una identidad Chrome sobre Windows
// coherente con ChromeLayoutSet.
func DefaultIdentity() Identity {
	return Identity{
		UserAgent:      "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
		AcceptLanguage: "en-US,en;q=0.9",
		Platform:       "Windows",
		SecChUA:        `"Chromium";v="120", "Google Chrome";v="120", "Not_A Brand";v="24"`,
		SecChUAMobile:  "?0",
	}
}

// slotsIgnorados son gestionados por net/http/Jar/Transport.
var slotsIgnorados = map[string]bool{
	"cookie":            true,
	"accept-encoding":   true,
	"content-length":    true,
	"host":              true,
	"connection":        true,
	"transfer-encoding": true,
	"keep-alive":        true,
	"te":                true,
	"trailer":           true,
	"upgrade":           true,
}

// Builder materializa requests a partir de Specs.
type Builder struct {
	id      Identity
	layouts parametros.LayoutSet
}

// NewBuilder crea un Builder con la identidad y el set de layouts dados.
func NewBuilder(id Identity, layouts parametros.LayoutSet) *Builder {
	return &Builder{id: id, layouts: layouts}
}

// DefaultBuilder devuelve un Builder Chrome con identidad por defecto.
func DefaultBuilder() *Builder {
	return NewBuilder(DefaultIdentity(), parametros.ChromeLayoutSet)
}

// Layouts expone el LayoutSet activo (para inspecciÃ³n/tests).
func (b *Builder) Layouts() parametros.LayoutSet { return b.layouts }

// Build construye la *http.Request del Spec. No la ejecuta.
// Devuelve error si la URL es invÃ¡lida o falta Method.
func (b *Builder) Build(spec *Spec) (*http.Request, error) {
	if spec == nil {
		return nil, fmt.Errorf("builder: spec nil")
	}
	method := strings.ToUpper(strings.TrimSpace(spec.Method))
	if method == "" {
		method = http.MethodGet
	}

	u, err := url.Parse(spec.URL)
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("builder: URL invÃ¡lida %q", spec.URL)
	}

	var bodyReader *bytes.Reader
	if len(spec.Body) > 0 {
		bodyReader = bytes.NewReader(spec.Body)
	}

	var req *http.Request
	if bodyReader != nil {
		req, err = http.NewRequest(method, spec.URL, bodyReader)
	} else {
		req, err = http.NewRequest(method, spec.URL, nil)
	}
	if err != nil {
		return nil, fmt.Errorf("builder: creando request: %w", err)
	}

	// Aplicar layout del RequestKind.
	layout := b.layouts.Get(spec.Kind)
	for _, slot := range layout.Slots {
		name := strings.ToLower(slot.Name)
		if strings.HasPrefix(name, ":") || slotsIgnorados[name] {
			continue
		}

		// StaticValue tiene prioridad: es un valor fijo del layout.
		value := slot.StaticValue
		if value == "" {
			var ok bool
			value, ok = b.resolveSlot(name, u, spec)
			if !ok {
				if slot.Required {
					return nil, fmt.Errorf("builder: slot requerido %q sin valor resoluble", name)
				}
				continue
			}
		}
		if value == "" {
			continue
		}
		req.Header.Set(name, value)
	}

	// Headers extra del Spec (pueden sobreescribir los del layout).
	for k, vs := range spec.Headers {
		req.Header.Del(k)
		for _, v := range vs {
			req.Header.Add(k, v)
		}
	}

	// Evitar que stdlib envíe "Go-http-client/1.1" en KindRaw cuando el caller
	// no indicó un User-Agent explícito.
	if req.Header.Get("User-Agent") == "" && b.id.UserAgent != "" {
		req.Header.Set("User-Agent", b.id.UserAgent)
	}

	return req, nil
}

// resolveSlot obtiene el valor de un slot dinÃ¡mico. Devuelve
// (valor, true) si el slot debe escribirse; ("", false) si debe
// omitirse (gestionado por stdlib o no aplica a esta identidad).
func (b *Builder) resolveSlot(name string, u *url.URL, spec *Spec) (string, bool) {
	origin := u.Scheme + "://" + u.Host

	switch name {
	case "user-agent":
		return b.id.UserAgent, b.id.UserAgent != ""
	case "accept-language":
		return b.id.AcceptLanguage, b.id.AcceptLanguage != ""
	case "accept":
		return "*/*", true
	case "sec-ch-ua":
		return b.id.SecChUA, b.id.SecChUA != ""
	case "sec-ch-ua-mobile":
		return b.id.SecChUAMobile, b.id.SecChUAMobile != ""
	case "sec-ch-ua-platform":
		if b.id.Platform == "" {
			return "", false
		}
		return `"` + b.id.Platform + `"`, true
	case "sec-gpc":
		if b.id.SecGPC {
			return "1", true
		}
		return "", false
	case "origin":
		return origin, true
	case "referer":
		if spec.Referer != "" {
			return spec.Referer, true
		}
		return origin + "/", true
	case "sec-fetch-site":
		return "same-origin", true
	case "sec-fetch-mode", "sec-fetch-dest":
		return "", false // siempre StaticValue en los layouts
	case "content-type":
		if ct := headerValue(spec.Headers, "content-type"); ct != "" {
			return ct, true
		}
		if len(spec.Body) > 0 {
			return "application/json", true
		}
		return "", false
	default:
		return "", false
	}
}

// headerValue busca un header case-insensitive en el mapa extra.
func headerValue(h map[string][]string, name string) string {
	for k, vs := range h {
		if strings.EqualFold(k, name) && len(vs) > 0 {
			return vs[0]
		}
	}
	return ""
}
