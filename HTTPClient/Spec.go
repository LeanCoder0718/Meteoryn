package httpclient

import parametros "github.com/LeanCoder0718/Meteoryn/HTTPClient/Parametros"

// Spec describe una petición HTTP a ejecutar por una Session.
type Spec struct {
	Method      string
	URL         string
	Body        []byte
	Headers     map[string][]string
	Kind        parametros.RequestKind
	Referer     string
	MaxAttempts int
	// FollowRedirects sobrescribe cfg.Browser.FollowRedirects por petición
	// (nil = usa el valor de Config, por defecto false).
	FollowRedirects  *bool
	MaxResponseBytes int64 // Límite opcional por request (0 = usa Transport.MaxResponseBodyBytes)
	// PreferSameIP: en el PRIMER fallo de transporte (err de red/
	// proxy, no respuesta HTTP) prefiere ActionReconnect — misma IP
	// de salida, conexión nueva — en vez de rotar proxy. Útil en
	// flujos encadenados donde la sesión ya está anclada a una IP
	// (p.ej. segundo request tras crear un anon-user). Si el fallo
	// persiste o llega como respuesta (450, geo-block, challenge),
	// la rotación de proxy se mantiene.
	PreferSameIP bool
}

// Bool retorna un puntero a b para campos opcionales como Spec.FollowRedirects.
func Bool(b bool) *bool { return &b }
