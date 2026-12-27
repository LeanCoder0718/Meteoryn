package progress

import (
	"context"
	"sync"

	GeoRoute "RABBIT/HTTPClient/Geo"
)

var (
	defaultDetector     *GeoRoute.CountryDetector
	defaultDetectorOnce sync.Once
)

func getDefaultCountryDetector() *GeoRoute.CountryDetector {
	defaultDetectorOnce.Do(func() {
		defaultDetector = GeoRoute.NewCountryDetector(50000)
	})
	return defaultDetector
}

// Line representa una línea individual leída del archivo con su metadato y payload.
type Line struct {
	ID      uint64      // Identificador secuencial único (1-indexed)
	Content []byte      // Payload binario/texto de la línea (excluyendo \r y \n)
	Country string      // Código de país detectado por GeoRoute (ej. "ES", "PE", "US", "XX")
	State   interface{} // Preserva el estado del procesado para reanudación por etapas en reintentos
}

// Context genera un context.Context asociado a la línea que transporta su código de país
// detectado ("ES", "PE", "US", "XX"). Si Country ya fue resuelto, únicamente lee l.Country
// sin re-escanear el contenido; si aún estaba vacío, detecta una sola vez y guarda Country.
// Si se provee un contexto padre (ej: con timeout o cancelación global), lo preserva y decora.
func (l *Line) Context(parent ...context.Context) context.Context {
	ctx := context.Background()
	if len(parent) > 0 && parent[0] != nil {
		ctx = parent[0]
	}
	if l.Country != "" {
		return GeoRoute.WithCountry(ctx, l.Country)
	}
	country := "XX"
	if len(l.Content) > 0 {
		if detected := string(getDefaultCountryDetector().Detect(string(l.Content))); detected != "" {
			country = detected
		}
	}
	l.Country = country
	return GeoRoute.WithCountry(ctx, country)
}

// DetectCountry resuelve una sola vez y guarda l.Country si aún está vacío.
func (l *Line) DetectCountry() string {
	return l.GetCountry()
}

// String retorna el payload de la línea como cadena de texto.
func (l *Line) String() string {
	return string(l.Content)
}

// GetCountry retorna el código de país detectado, resolviéndolo una sola vez si aún está vacío.
func (l *Line) GetCountry() string {
	if l.Country != "" {
		return l.Country
	}
	if len(l.Content) > 0 {
		l.Country = string(getDefaultCountryDetector().Detect(string(l.Content)))
	}
	if l.Country == "" {
		l.Country = "XX"
	}
	return l.Country
}

// Chunk representa un bloque contiguo de N líneas asignado a un worker.
type Chunk struct {
	SequenceID   uint64 // ID de secuencia del chunk (1-indexed)
	StartOffset  int64  // Offset en bytes de inicio en el archivo original
	EndOffset    int64  // Offset en bytes de fin en el archivo original
	Lines        []Line // Colección de líneas contenidas en el bloque
	trackedBytes int64  // Peso total reservado en memoryBudget para este chunk
}
