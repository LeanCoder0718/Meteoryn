package progress

import (
	"context"
	"sync"

	GeoRoute "github.com/LeanCoder0718/Meteoryn/HTTPClient/Geo"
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

// Line representa una lÃ­nea individual leÃ­da del archivo con su metadato y payload.
type Line struct {
	ID      uint64      // Identificador secuencial Ãºnico (1-indexed)
	Content []byte      // Payload binario/texto de la lÃ­nea (excluyendo \r y \n)
	Country string      // CÃ³digo de paÃ­s detectado por GeoRoute (ej. "ES", "PE", "US", "XX")
	State   interface{} // Preserva el estado del procesado para reanudaciÃ³n por etapas en reintentos
}

// Context genera un context.Context asociado a la lÃ­nea que transporta su cÃ³digo de paÃ­s
// detectado ("ES", "PE", "US", "XX"). Si Country ya fue resuelto, Ãºnicamente lee l.Country
// sin re-escanear el contenido; si aÃºn estaba vacÃ­o, detecta una sola vez y guarda Country.
// Si se provee un contexto padre (ej: con timeout o cancelaciÃ³n global), lo preserva y decora.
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

// DetectCountry resuelve una sola vez y guarda l.Country si aÃºn estÃ¡ vacÃ­o.
func (l *Line) DetectCountry() string {
	return l.GetCountry()
}

// String retorna el payload de la lÃ­nea como cadena de texto.
func (l *Line) String() string {
	return string(l.Content)
}

// GetCountry retorna el cÃ³digo de paÃ­s detectado, resolviÃ©ndolo una sola vez si aÃºn estÃ¡ vacÃ­o.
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

// Chunk representa un bloque contiguo de N lÃ­neas asignado a un worker.
type Chunk struct {
	SequenceID   uint64 // ID de secuencia del chunk (1-indexed)
	StartOffset  int64  // Offset en bytes de inicio en el archivo original
	EndOffset    int64  // Offset en bytes de fin en el archivo original
	Lines        []Line // ColecciÃ³n de lÃ­neas contenidas en el bloque
	trackedBytes int64  // Peso total reservado en memoryBudget para este chunk
}
