package geo

import (
	"errors"
	"fmt"
	"sync/atomic"
)

var (
	ErrNoProxiesAvailable = errors.New("georoute: no hay proxies configurados en el pool")
)

// ProxyAssignmentEngine administra la asignación y transformación regional de proxies.
type ProxyAssignmentEngine struct {
	baseProxies []ParsedProxy
	provider    ProxyProvider
	rrIndex     atomic.Uint64
	sticky      StickyConfig
}

// NewProxyAssignmentEngine crea una nueva instancia de asignación de proxies.
func NewProxyAssignmentEngine(rawProxies []string, provider ProxyProvider) (*ProxyAssignmentEngine, error) {
	return NewProxyAssignmentEngineSticky(rawProxies, provider, StickyConfig{})
}

// NewProxyAssignmentEngineSticky crea el engine con soporte sticky:
// AssignForSession inyecta -session-<id> / ;sessid.<id> en el username.
func NewProxyAssignmentEngineSticky(rawProxies []string, provider ProxyProvider, sticky StickyConfig) (*ProxyAssignmentEngine, error) {
	if provider == nil {
		provider = NewTemplateProvider(DefaultCRProviderConfig())
	}

	parsedList := make([]ParsedProxy, 0, len(rawProxies))
	for _, raw := range rawProxies {
		p, err := ParseProxy(raw)
		if err != nil {
			continue // Omitir entradas malformadas sin causar panic
		}
		parsedList = append(parsedList, p)
	}

	return &ProxyAssignmentEngine{
		baseProxies: parsedList,
		provider:    provider,
		sticky:      sticky,
	}, nil
}

// TotalProxies retorna la cantidad de proxies base válidos en el engine.
func (e *ProxyAssignmentEngine) TotalProxies() int {
	return len(e.baseProxies)
}

// Assign selecciona el siguiente proxy base en Round-Robin y le aplica la transformación para el país dado.
func (e *ProxyAssignmentEngine) Assign(country CountryCode) (string, error) {
	n := len(e.baseProxies)
	if n == 0 {
		return "", ErrNoProxiesAvailable
	}

	// 1. Selección Round-Robin atómica
	idx := int((e.rrIndex.Add(1) - 1) % uint64(n))
	baseProxy := e.baseProxies[idx]

	// 2. Transformar según el país (si country == Unknown se genera proxy general)
	transformed, err := e.provider.Transform(baseProxy, country)
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrProxyTransformation, err)
	}

	return transformed, nil
}

// AssignForSession selecciona el siguiente proxy y, si el engine fue
// creado con StickyConfig habilitado, inyecta el token -session-<id> /
// ;sessid.<id> en el username usando el stickyID de la sesión.
// stickyID debe ser estable durante toda la sesión lógica.
func (e *ProxyAssignmentEngine) AssignForSession(country CountryCode, stickyID string) (string, error) {
	transformed, err := e.Assign(country)
	if err != nil {
		return "", err
	}

	token := e.sticky.ResolveToken(stickyID)
	if token == "" {
		return transformed, nil
	}

	if final := applyStickyToResolved(transformed, token); final != "" {
		return final, nil
	}
	return transformed, nil
}
