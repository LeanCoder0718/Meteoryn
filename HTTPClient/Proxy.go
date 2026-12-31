package httpclient

import (
	Geo "github.com/LeanCoder0718/Meteoryn/HTTPClient/Geo"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
)

// ============================================================
// ERRORES
// ============================================================

// Errores identificables mediante errors.Is().
var (
	ErrInvalidProxy        = errors.New("georoute: formato de proxy invÃ¡lido")
	ErrInvalidRegion       = errors.New("georoute: regiÃ³n de proxy invÃ¡lida")
	ErrProxyTransformation = errors.New("georoute: error transformando proxy")
	ErrUnsupportedProvider = errors.New("georoute: proveedor de proxy no soportado")
)

// ============================================================
// TIPOS Y ESTRUCTURAS
// ============================================================

// Type identifica el protocolo utilizado por el proxy.
type Type string

const (
	TypeHTTP   Type = "http"
	TypeHTTPS  Type = "https"
	TypeSOCKS5 Type = "socks5"
)

// Entry representa las credenciales y direcciÃ³n de un proxy.
type Entry struct {
	Host string
	Port string
	User string
	Pass string
}

// key devuelve una clave de identificaciÃ³n del endpoint.
// No incluye las credenciales.
func (e Entry) key() string {
	return net.JoinHostPort(e.Host, e.Port)
}

// HasAuth indica si el proxy tiene usuario configurado.
func (e Entry) HasAuth() bool {
	return e.User != ""
}

// ParsedProxy contiene la representaciÃ³n normalizada de un proxy.
type ParsedProxy struct {
	Scheme       string
	Host         string
	Port         string
	Username     string
	BaseUsername string
	Password     string
	Region       string
	Raw          string
}

// ============================================================
// PREFIJOS REGIONALES
// ============================================================

// Los prefijos se mantienen centralizados para que tanto la
// detecciÃ³n como la eliminaciÃ³n del identificador regional
// utilicen exactamente los mismos patrones.
//
// Se priorizan los patrones mÃ¡s especÃ­ficos.
var regionalPrefixes = []string{
	"-zone-custom-region-",
	"_zone-custom-region-",
	"-zone-custom-",
	"_zone-custom_",
	"-country-",
	"_country-",
	"_country_",
	":country:",
	"-region-",
	"_region-",
	"_region_",
	":region:",
	"-cc-",
	"_cc-",
	"__cr.",
	".cr.",
	"-cr-",
	"_cr_",
	"-loc-",
	"_loc-",
	"-geo-",
	"_geo-",
	"-c-",
	"_c-",
	"-zone-",
	"_zone_",
}

// ============================================================
// PARSEO PRINCIPAL
// ============================================================

// ParseProxy analiza un proxy y devuelve sus componentes.
//
// Formatos soportados:
//
//  1. URL:
//     http://user:pass@host:8080
//
//  2. URL sin autenticaciÃ³n:
//     http://host:8080
//
//  3. Formato clÃ¡sico:
//     host:8080
//
//  4. Formato clÃ¡sico con autenticaciÃ³n:
//     host:8080:user:pass
//
// TambiÃ©n reconoce etiquetas regionales dentro del username.
func ParseProxy(raw string) (ParsedProxy, error) {
	raw = strings.TrimSpace(raw)

	if raw == "" {
		return ParsedProxy{}, fmt.Errorf(
			"%w: cadena vacÃ­a",
			ErrInvalidProxy,
		)
	}

	p := ParsedProxy{
		Raw: raw,
	}

	working := raw

	// --------------------------------------------------------
	// 1. Detectar el esquema.
	// --------------------------------------------------------

	if idx := strings.Index(working, "://"); idx >= 0 {
		p.Scheme = strings.ToLower(working[:idx])
		working = working[idx+3:]

		if !isSupportedScheme(p.Scheme) {
			return ParsedProxy{}, fmt.Errorf(
				"%w: esquema no soportado %q",
				ErrInvalidProxy,
				p.Scheme,
			)
		}
	}

	// --------------------------------------------------------
	// 2. Separar autenticaciÃ³n y direcciÃ³n.
	// --------------------------------------------------------

	if at := strings.LastIndexByte(working, '@'); at >= 0 {
		// Formato:
		// username:password@host:port

		userInfo := working[:at]
		hostPort := working[at+1:]

		if err := parseUserInfo(userInfo, &p); err != nil {
			return ParsedProxy{}, err
		}

		host, port, err := net.SplitHostPort(hostPort)
		if err != nil {
			return ParsedProxy{}, fmt.Errorf(
				"%w: host:port invÃ¡lido: %v",
				ErrInvalidProxy,
				err,
			)
		}

		p.Host = host
		p.Port = port

	} else {
		// Formato clÃ¡sico:
		// host:port
		// host:port:user:pass

		if err := parseLegacyProxy(working, &p); err != nil {
			return ParsedProxy{}, err
		}
	}

	// --------------------------------------------------------
	// 3. Extraer la regiÃ³n del username.
	// --------------------------------------------------------

	p.extractRegionFromUsername()

	// --------------------------------------------------------
	// 4. Validar la estructura.
	// --------------------------------------------------------

	if err := p.Validate(); err != nil {
		return ParsedProxy{}, err
	}

	return p, nil
}

// isSupportedScheme valida los protocolos reconocidos.
func isSupportedScheme(scheme string) bool {
	switch scheme {
	case "http", "https", "socks5":
		return true
	default:
		return false
	}
}

// parseUserInfo separa username y password.
//
// PathUnescape permite decodificar escapes porcentuales sin
// convertir el carÃ¡cter '+' en un espacio.
func parseUserInfo(raw string, p *ParsedProxy) error {
	parts := strings.SplitN(raw, ":", 2)

	username, err := url.PathUnescape(parts[0])
	if err != nil {
		return fmt.Errorf(
			"%w: username mal codificado",
			ErrInvalidProxy,
		)
	}

	p.Username = username

	if len(parts) == 2 {
		password, err := url.PathUnescape(parts[1])
		if err != nil {
			return fmt.Errorf(
				"%w: password mal codificada",
				ErrInvalidProxy,
			)
		}

		p.Password = password
	}

	return nil
}

// parseLegacyProxy procesa los formatos sin esquema URL.
func parseLegacyProxy(raw string, p *ParsedProxy) error {
	if strings.HasPrefix(raw, "[") {
		endBracket := strings.IndexByte(raw, ']')
		if endBracket <= 1 || endBracket+1 >= len(raw) || raw[endBracket+1] != ':' {
			return fmt.Errorf("%w: host IPv6 invÃ¡lido", ErrInvalidProxy)
		}
		p.Host = raw[1:endBracket]
		rest := raw[endBracket+2:]
		parts := strings.Split(rest, ":")
		switch len(parts) {
		case 1:
			p.Port = parts[0]
		case 3:
			p.Port = parts[0]
			p.Username = parts[1]
			p.Password = parts[2]
		default:
			return fmt.Errorf(
				"%w: cantidad inesperada de campos: %d",
				ErrInvalidProxy,
				len(parts)+1,
			)
		}
		return nil
	}

	parts := strings.Split(raw, ":")

	switch len(parts) {
	case 2:
		p.Host = parts[0]
		p.Port = parts[1]

	case 4:
		p.Host = parts[0]
		p.Port = parts[1]
		p.Username = parts[2]
		p.Password = parts[3]

	default:
		return fmt.Errorf(
			"%w: cantidad inesperada de campos: %d",
			ErrInvalidProxy,
			len(parts),
		)
	}

	return nil
}

// ============================================================
// VALIDACIÃ“N
// ============================================================

// Validate comprueba que el proxy tenga un host y puerto vÃ¡lidos.
func (p ParsedProxy) Validate() error {
	host := strings.TrimSpace(p.Host)

	if host == "" {
		return fmt.Errorf(
			"%w: host vacÃ­o",
			ErrInvalidProxy,
		)
	}

	if strings.ContainsAny(host, " \t\r\n/@") {
		return fmt.Errorf(
			"%w: caracteres invÃ¡lidos en host",
			ErrInvalidProxy,
		)
	}

	port, err := strconv.Atoi(p.Port)
	if err != nil || port < 1 || port > 65535 {
		return fmt.Errorf(
			"%w: puerto invÃ¡lido %q",
			ErrInvalidProxy,
			p.Port,
		)
	}

	return nil
}

// ============================================================
// DETECCIÃ“N REGIONAL
// ============================================================

// extractRegionFromUsername detecta una regiÃ³n dentro del usuario
// y conserva el username original.
//
// Ejemplos:
//
// user__cr.us
// user-country-es
// user-zone-custom-region-MX
//
// Resultado:
//
// Username     = user__cr.us
// BaseUsername = user
// Region       = us
func (p *ParsedProxy) extractRegionFromUsername() {
	p.BaseUsername = p.Username
	p.Region = ""

	if p.Username == "" {
		return
	}

	region, prefix, suffix, _, found :=
		ExtractCountryFromUsername(p.Username)

	if !found {
		return
	}

	p.Region = strings.ToLower(region)
	p.BaseUsername = stripRegionalPrefix(prefix, suffix)
}

// ExtractCountryFromUsername detecta etiquetas regionales.
//
// Devuelve:
//
// detectedRegion: cÃ³digo detectado.
// prefixStr:       parte anterior y marcador regional.
// suffixStr:       parte posterior al cÃ³digo.
// isUpper:         indica si el cÃ³digo original estaba en mayÃºsculas.
// found:           indica si se encontrÃ³ una regiÃ³n.
//
// No modifica el username original.
func ExtractCountryFromUsername(user string) (detectedRegion string, prefixStr string, suffixStr string, isUpper bool, found bool) {
	if user == "" {
		return "", "", "", false, false
	}

	// --------------------------------------------------------
	// 1. Buscar primero patrones conocidos.
	// --------------------------------------------------------

	for _, marker := range regionalPrefixes {
		idx := strings.Index(user, marker)
		if idx < 0 {
			continue
		}

		start := idx + len(marker)
		region, end := extractRegionToken(user, start)

		if len(region) < 2 {
			continue
		}

		// Los patrones conocidos pueden contener nombres de
		// regiÃ³n personalizados. Se conserva el comportamiento
		// original de aceptar tokens de al menos dos caracteres.
		return region,
			user[:start],
			user[end:],
			region == strings.ToUpper(region),
			true
	}

	// --------------------------------------------------------
	// 2. Buscar cÃ³digos ISO-2 con delimitadores generales.
	// --------------------------------------------------------

	const delimiters = "-_.:=/"

	for i := 0; i < len(user); i++ {
		if !strings.ContainsRune(delimiters, rune(user[i])) {
			continue
		}

		start := i + 1
		end := start + 2

		if end > len(user) {
			continue
		}

		candidate := user[start:end]

		if !IsValidISOCountry(candidate) {
			continue
		}

		// Evita aceptar una coincidencia dentro de un token
		// mÃ¡s largo, como "user-usa".
		if end < len(user) &&
			!strings.ContainsRune(delimiters+";@", rune(user[end])) {
			continue
		}

		return candidate,
			user[:start],
			user[end:],
			candidate == strings.ToUpper(candidate),
			true
	}

	return "", "", "", false, false
}

// extractRegionToken extrae el token regional y su posiciÃ³n final.
func extractRegionToken(user string, start int) (string, int) {
	if start >= len(user) {
		return "", start
	}

	end := start

	for end < len(user) {
		c := user[end]

		if strings.ContainsRune("_-:;@", rune(c)) {
			break
		}

		end++
	}

	return user[start:end], end
}

// stripRegionalPrefix elimina exclusivamente el marcador y
// cÃ³digo regional detectados.
//
// Si no reconoce el marcador, no elimina caracteres arbitrariamente.
func stripRegionalPrefix(prefixStr, suffixStr string) string {
	for _, marker := range regionalPrefixes {
		if strings.HasSuffix(prefixStr, marker) {
			return prefixStr[:len(prefixStr)-len(marker)] + suffixStr
		}
	}

	// En detecciÃ³n genÃ©rica, prefixStr termina con el delimitador
	// que precede al cÃ³digo ISO.
	if len(prefixStr) > 0 {
		last := prefixStr[len(prefixStr)-1]

		if strings.ContainsRune("-_.:=/", rune(last)) {
			return prefixStr[:len(prefixStr)-1] + suffixStr
		}
	}

	return prefixStr + suffixStr
}

// IsValidISOCountry comprueba si el cÃ³digo es un paÃ­s admitido
// o uno de los comodines especiales.
func IsValidISOCountry(code string) bool {
	country := strings.ToUpper(strings.TrimSpace(code))

	if country == "ANY" || country == "ALL" {
		return true
	}

	_, ok := Geo.IsoCountrySet[country]
	return ok
}

// ============================================================
// CONVERSIÃ“N A ENTRY
// ============================================================

// parseEntry convierte un proxy en Entry.
//
// Se mantiene como funciÃ³n interna para no alterar la API existente.
func parseEntry(raw string) (Entry, bool) {
	p, err := ParseProxy(raw)
	if err != nil {
		return Entry{}, false
	}

	return Entry{
		Host: p.Host,
		Port: p.Port,
		User: p.Username,
		Pass: p.Password,
	}, true
}

// ============================================================
// SESIONES STICKY
// ============================================================

// FormatProxyUserWithSession agrega o reemplaza el identificador
// de sesiÃ³n del username. Delega en geo.FormatProxyUserWithSession:
// una Ãºnica fuente de verdad compartida por HTTPClient y Geo.
//
// Reconoce dos familias de formatos:
//
//	DataImpulse: user__cr.br;sessid.123
//	EstÃ¡ndar:    user-country-br-session-123
//
// Conserva la etiqueta regional y otros parÃ¡metros existentes.
func FormatProxyUserWithSession(user, sessionID string) string {
	return Geo.FormatProxyUserWithSession(user, sessionID)
}

// NewStickyID genera un identificador de sesiÃ³n Ãºnico (UUID v4
// completo). Delega en geo.NewStickyID.
func NewStickyID() string { return Geo.NewStickyID() }

// ShortStickyToken deriva un identificador compacto sin guiones de
// longitud exacta `length` a partir de un stickyID. Delega en
// geo.ShortStickyToken.
func ShortStickyToken(stickyID string, length int) string {
	return Geo.ShortStickyToken(stickyID, length)
}

// ============================================================
// RECONSTRUCCIÃ“N DE URL
// ============================================================

// URLString reconstruye la direcciÃ³n completa del proxy.
//
// Si ParsedProxy no tiene esquema, utiliza defaultScheme.
// Si tampoco existe, utiliza HTTP.
//
// url.UserPassword se encarga de codificar correctamente las
// credenciales y net.JoinHostPort soporta direcciones IPv6.
func (p ParsedProxy) URLString(defaultScheme string) string {
	scheme := p.Scheme

	if scheme == "" {
		scheme = strings.ToLower(defaultScheme)
	}

	if scheme == "" {
		scheme = "http"
	}

	hostPort := net.JoinHostPort(p.Host, p.Port)

	if p.Username == "" && p.Password == "" {
		return scheme + "://" + hostPort
	}

	userInfo := url.UserPassword(
		p.Username,
		p.Password,
	)

	return scheme + "://" + userInfo.String() + "@" + hostPort
}

// ProxyURL construye la URL del proxy lista para http.Transport.Proxy.
// scheme admite "http", "https" o "socks5" (net/http los soporta
// nativamente). Las credenciales se codifican con url.UserPassword.
func (e Entry) ProxyURL(scheme string) (*url.URL, error) {
	if scheme == "" {
		scheme = "http"
	}
	scheme = strings.ToLower(scheme)

	hostPort := net.JoinHostPort(e.Host, e.Port)

	if e.User == "" && e.Pass == "" {
		return url.Parse(scheme + "://" + hostPort)
	}

	u := &url.URL{
		Scheme: scheme,
		Host:   hostPort,
		User:   url.UserPassword(e.User, e.Pass),
	}
	return u, nil
}

// ProxyURLString devuelve la representaciÃ³n string de ProxyURL.
func (e Entry) ProxyURLString(scheme string) string {
	u, err := e.ProxyURL(scheme)
	if err != nil {
		return ""
	}
	return u.String()
}
