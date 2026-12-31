package geo

import (
	"strings"

	"github.com/google/uuid"
)

// StickyConfig controla la inyección del identificador de sesión
// (-session-<id> / ;sessid.<id>) en el username del proxy.
//
// Cuando Enabled es true, cada sesión lógica genera un token estable
// que pinnea la IP de salida del proveedor durante su TTL.
// SessionLength <= 0 usa el default (10 caracteres).
type StickyConfig struct {
	Enabled       bool
	SessionLength int
}

// DefaultStickySessionLength es la longitud por defecto del token
// cuando StickyConfig.SessionLength no está definida.
const DefaultStickySessionLength = 10

// NewStickyID genera un identificador de sesión único (UUID v4 completo).
// El token compacto se deriva con ShortStickyToken.
func NewStickyID() string {
	return uuid.NewString()
}

// ShortStickyToken deriva un identificador compacto sin guiones de longitud
// exacta `length` a partir de un stickyID. Si length <= 0 usa
// DefaultStickySessionLength. Si el stickyID no alcanza, completa con
// material aleatorio adicional para garantizar la longitud exacta.
func ShortStickyToken(stickyID string, length int) string {
	if length <= 0 {
		length = DefaultStickySessionLength
	}
	clean := strings.ReplaceAll(stickyID, "-", "")
	for len(clean) < length {
		clean += strings.ReplaceAll(uuid.NewString(), "-", "")
	}
	return clean[:length]
}

// ResolveToken devuelve el token final a inyectar según la configuración.
// Retorna "" si sticky está deshabilitado o no hay ID de sesión.
func (c StickyConfig) ResolveToken(stickyID string) string {
	if !c.Enabled || stickyID == "" {
		return ""
	}
	return ShortStickyToken(stickyID, c.SessionLength)
}

// FormatProxyUserWithSession agrega o reemplaza el identificador de
// sesión sticky en el username del proxy.
//
// Reconoce dos familias de formatos:
//
//	DataImpulse:  user__cr.br;sessid.123
//	Estándar:     user-country-br-session-123
//
// Conserva la etiqueta regional y cualquier otro parámetro existente.
// Es la ÚNICA implementación canónica del proyecto: tanto HTTPClient
// (Proxy.go) como Geo (ProxyManager/AssignmentEngine) delegan aquí.
func FormatProxyUserWithSession(user, sessionID string) string {
	if user == "" || sessionID == "" {
		return user
	}

	// 1. Formato DataImpulse (__cr. / __sessid. / __sid. o sufijo __).
	if strings.Contains(user, "__cr.") ||
		strings.Contains(user, "__sessid.") ||
		strings.Contains(user, "__sid.") ||
		strings.HasSuffix(user, "__") {
		clean := removeStickySession(
			user,
			[]string{
				";sessid.",
				";sid.",
				"__sessid.",
				"__sid.",
			},
			";_:@",
		)

		clean = strings.TrimRight(clean, ";")

		if strings.HasSuffix(clean, "__") {
			return clean + "sessid." + sessionID
		}

		return clean + ";sessid." + sessionID
	}

	// 2. Formato estándar (-session-<id>).
	clean := removeStickySession(
		user,
		[]string{"-session-"},
		"-_:@",
	)

	clean = strings.TrimRight(clean, "-_")

	return clean + "-session-" + sessionID
}

// removeStickySession elimina el identificador de sesión anterior
// sin modificar el resto del username.
func removeStickySession(user string, markers []string, delimiters string) string {
	for _, marker := range markers {
		idx := strings.Index(user, marker)
		if idx < 0 {
			continue
		}

		start := idx + len(marker)
		rest := user[start:]

		end := strings.IndexAny(rest, delimiters)

		if end < 0 {
			return user[:idx]
		}

		return user[:idx] + rest[end:]
	}

	return user
}
