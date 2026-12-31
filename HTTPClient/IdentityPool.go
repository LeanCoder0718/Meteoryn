package httpclient

import (
	"fmt"
	"math/rand/v2"
	"sync"

	parametros "RABBIT/HTTPClient/Parametros"
)

// ============================================================
// IDENTITY POOL — HUELLA DE NAVEGADOR ROTADA POR SESIÓN
// ============================================================
//
// IdentityPool reparte identidades coherentes (User-Agent +
// Accept-Language + client hints + familia de layouts) entre las
// sesiones que lo usan vía WithIdentityPool. Cada sesión conserva
// SU identidad durante toda su vida; la diversidad aparece ENTRE
// sesiones.
//
// El pool mezcla dos fuentes:
//   - Entradas estáticas: identidades fijas (p.ej. Firefox).
//   - Generadores: funciones que producen una identidad NUEVA en
//     cada llamada — la versión de Chrome se sortea en cada sesión
//     dentro del rango configurado, junto con SO e idioma.
//
// Así no hay catálogo repetido: miles de sesiones pueden tener
// millones de combinaciones UA/sec-ch-ua distintas.
//
// Limitación honesta: con net/http stdlib no se puede controlar el
// ClientHello TLS (JA3/JA4), así que la huella TLS sigue siendo la
// de Go. El pool solo diversifica la capa de headers/UA.

// IdentityEntry es una identidad + su set de layouts coherentes.
type IdentityEntry struct {
	id      Identity
	layouts parametros.LayoutSet
}

// NewIdentityEntry construye un IdentityEntry para usarlo en NewIdentityPoolFrom o AddGenerator.
func NewIdentityEntry(id Identity, layouts parametros.LayoutSet) IdentityEntry {
	return IdentityEntry{id: id, layouts: layouts}
}

type identityEntry = IdentityEntry

// IdentityPool es thread-safe y pensado para compartirse.
type IdentityPool struct {
	mu      sync.Mutex
	entries []IdentityEntry
	gens    []func() IdentityEntry
	next    int
}

// NewIdentityPool crea un pool con el catálogo por defecto:
// generador de Chrome con versión aleatoria (150-157), SO e idioma
// sorteados por sesión + Firefox estático.
func NewIdentityPool() *IdentityPool {
	return &IdentityPool{
		gens:    []func() identityEntry{randomChromeIdentity},
		entries: []identityEntry{firefoxEntry()},
	}
}

// NewIdentityPoolFrom crea un pool con entradas estáticas explícitas.
// Para mezclar generadores usa NewIdentityPool y añade los tuyos con
// AddGenerator.
func NewIdentityPoolFrom(entries []IdentityEntry) *IdentityPool {
	p := &IdentityPool{}
	for _, e := range entries {
		if e.id.UserAgent != "" {
			p.entries = append(p.entries, e)
		}
	}
	return p
}

// AddGenerator añade una función que produce identidades nuevas en
// cada llamada. Cada generador cuenta como una "fuente" más en el
// sorteo de NextEntry (misma probabilidad que una entrada estática).
func (p *IdentityPool) AddGenerator(gen func() IdentityEntry) {
	if p == nil || gen == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.gens = append(p.gens, gen)
}

// Next devuelve la siguiente identidad del pool.
// Equivale a DefaultIdentity() si el pool está vacío.
func (p *IdentityPool) Next() Identity {
	if p == nil {
		return DefaultIdentity()
	}
	id, _ := p.NextEntry()
	return id
}

// NextEntry devuelve identidad + layouts como pareja coherente.
// Si hay generadores, sortea entre TODAS las fuentes (estáticas +
// generadores); un generador produce una identidad fresca cada vez.
func (p *IdentityPool) NextEntry() (Identity, parametros.LayoutSet) {
	if p == nil {
		return DefaultIdentity(), parametros.ChromeLayoutSet
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	total := len(p.entries) + len(p.gens)
	if total == 0 {
		return DefaultIdentity(), parametros.ChromeLayoutSet
	}

	// Round-robin entre fuentes para distribución uniforme; los
	// generadores devuelven identidad nueva en cada llamada.
	idx := p.next % total
	p.next++

	if idx < len(p.entries) {
		e := p.entries[idx]
		return e.id, e.layouts
	}
	gen := p.gens[idx-len(p.entries)]
	e := gen()
	return e.id, e.layouts
}

// Len devuelve el número de fuentes del pool (estáticas + generadores).
func (p *IdentityPool) Len() int {
	if p == nil {
		return 0
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.entries) + len(p.gens)
}

// ============================================================
// GENERADORES DE IDENTIDAD
// ============================================================

const (
	chromeVersionMin = 150
	chromeVersionMax = 157 // inclusive
)

// randomChromeIdentity genera una identidad Chrome coherente con
// versión sorteada en [150,157], SO (Windows/macOS) e idioma
// (en-US / es-ES / en-GB) aleatorios. UA y sec-ch-ua usan SIEMPRE la
// misma versión — la coherencia es lo que un anti-bot verificaría.
func randomChromeIdentity() identityEntry {
	version := chromeVersionMin + rand.IntN(chromeVersionMax-chromeVersionMin+1)

	type osProfile struct {
		uaToken  string // fragmento de plataforma dentro del UA
		platform string // valor de sec-ch-ua-platform
	}
	oses := []osProfile{
		{`Windows NT 10.0; Win64; x64`, "Windows"},
		{`Macintosh; Intel Mac OS X 10_15_7`, "macOS"},
	}
	os := oses[rand.IntN(len(oses))]

	langs := []string{
		"en-US,en;q=0.9",
		"es-ES,es;q=0.9,en;q=0.8",
		"en-GB,en;q=0.9",
	}
	lang := langs[rand.IntN(len(langs))]

	return identityEntry{
		id: Identity{
			UserAgent: fmt.Sprintf(
				"Mozilla/5.0 (%s) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/%d.0.0.0 Safari/537.36",
				os.uaToken, version),
			AcceptLanguage: lang,
			Platform:       os.platform,
			SecChUA: fmt.Sprintf(
				`"Chromium";v="%d", "Google Chrome";v="%d", "Not_A Brand";v="24"`,
				version, version),
			SecChUAMobile: "?0",
		},
		layouts: parametros.ChromeLayoutSet,
	}
}

// firefoxEntry: Firefox no soporta client hints — sin sec-ch-ua*.
func firefoxEntry() identityEntry {
	return identityEntry{
		id: Identity{
			UserAgent:      "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:128.0) Gecko/20100101 Firefox/128.0",
			AcceptLanguage: "en-US,en;q=0.5",
			Platform:       "Windows",
		},
		layouts: parametros.FirefoxLayoutSet,
	}
}
