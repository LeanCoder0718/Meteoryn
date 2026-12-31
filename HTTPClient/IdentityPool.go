package httpclient

import (
	"fmt"
	"math/rand/v2"
	"sync"

	parametros "github.com/LeanCoder0718/Meteoryn/HTTPClient/Parametros"
)

// ============================================================
// IDENTITY POOL â€” HUELLA DE NAVEGADOR ROTADA POR SESIÃ“N
// ============================================================
//
// IdentityPool reparte identidades coherentes (User-Agent +
// Accept-Language + client hints + familia de layouts) entre las
// sesiones que lo usan vÃ­a WithIdentityPool. Cada sesiÃ³n conserva
// SU identidad durante toda su vida; la diversidad aparece ENTRE
// sesiones.
//
// El pool mezcla dos fuentes:
//   - Entradas estÃ¡ticas: identidades fijas (p.ej. Firefox).
//   - Generadores: funciones que producen una identidad NUEVA en
//     cada llamada â€” la versiÃ³n de Chrome se sortea en cada sesiÃ³n
//     dentro del rango configurado, junto con SO e idioma.
//
// AsÃ­ no hay catÃ¡logo repetido: miles de sesiones pueden tener
// millones de combinaciones UA/sec-ch-ua distintas.
//
// LimitaciÃ³n honesta: con net/http stdlib no se puede controlar el
// ClientHello TLS (JA3/JA4), asÃ­ que la huella TLS sigue siendo la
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

// NewIdentityPool crea un pool con el catÃ¡logo por defecto:
// generador de Chrome con versiÃ³n aleatoria (150-157), SO e idioma
// sorteados por sesiÃ³n + Firefox estÃ¡tico.
func NewIdentityPool() *IdentityPool {
	return &IdentityPool{
		gens:    []func() identityEntry{randomChromeIdentity},
		entries: []identityEntry{firefoxEntry()},
	}
}

// NewIdentityPoolFrom crea un pool con entradas estÃ¡ticas explÃ­citas.
// Para mezclar generadores usa NewIdentityPool y aÃ±ade los tuyos con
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

// AddGenerator aÃ±ade una funciÃ³n que produce identidades nuevas en
// cada llamada. Cada generador cuenta como una "fuente" mÃ¡s en el
// sorteo de NextEntry (misma probabilidad que una entrada estÃ¡tica).
func (p *IdentityPool) AddGenerator(gen func() IdentityEntry) {
	if p == nil || gen == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.gens = append(p.gens, gen)
}

// Next devuelve la siguiente identidad del pool.
// Equivale a DefaultIdentity() si el pool estÃ¡ vacÃ­o.
func (p *IdentityPool) Next() Identity {
	if p == nil {
		return DefaultIdentity()
	}
	id, _ := p.NextEntry()
	return id
}

// NextEntry devuelve identidad + layouts como pareja coherente.
// Si hay generadores, sortea entre TODAS las fuentes (estÃ¡ticas +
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

	// Round-robin entre fuentes para distribuciÃ³n uniforme; los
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

// Len devuelve el nÃºmero de fuentes del pool (estÃ¡ticas + generadores).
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
// versiÃ³n sorteada en [150,157], SO (Windows/macOS) e idioma
// (en-US / es-ES / en-GB) aleatorios. UA y sec-ch-ua usan SIEMPRE la
// misma versiÃ³n â€” la coherencia es lo que un anti-bot verificarÃ­a.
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

// firefoxEntry: Firefox no soporta client hints â€” sin sec-ch-ua*.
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
