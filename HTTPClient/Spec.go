package httpclient

import parametros "github.com/LeanCoder0718/Meteoryn/HTTPClient/Parametros"

// Spec describe una peticiÃ³n HTTP a ejecutar por una Session.
type Spec struct {
	Method      string
	URL         string
	Body        []byte
	Headers     map[string][]string
	Kind             parametros.RequestKind
	Referer          string
	MaxAttempts      int
	MaxResponseBytes int64 // LÃ­mite opcional por request (0 = usa Transport.MaxResponseBodyBytes)
	// PreferSameIP: en el PRIMER fallo de transporte (err de red/
	// proxy, no respuesta HTTP) prefiere ActionReconnect â€” misma IP
	// de salida, conexiÃ³n nueva â€” en vez de rotar proxy. Ãštil en
	// flujos encadenados donde la sesiÃ³n ya estÃ¡ anclada a una IP
	// (p.ej. segundo request tras crear un anon-user). Si el fallo
	// persiste o llega como respuesta (450, geo-block, challenge),
	// la rotaciÃ³n de proxy se mantiene.
	PreferSameIP bool
}
