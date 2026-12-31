package httpclient

import (
	Geo "github.com/LeanCoder0718/Meteoryn/HTTPClient/Geo"
	parametros "github.com/LeanCoder0718/Meteoryn/HTTPClient/Parametros"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
)

// NewGeoProxySource envuelve Geo.ProxyManager como ProxySource dinÃ¡mico para Session.
//
// CaracterÃ­sticas:
//   - Crea pools por paÃ­s bajo demanda (EnsurePool) cuando el contexto lleva Geo.CountryFromContext.
//   - Respeta el interruptor maestro Geo.ActiveApplyGeo.
//   - Protege gateways Ãºnicos (len(baseProxies) <= 1): evita cuarentenar/matar el Ãºnico endpoint
//     compartido por todos los workers cuando hay un error transitorio o rotaciÃ³n de IP sticky.
func NewGeoProxySource(pm *Geo.ProxyManager, baseProxies []Geo.ParsedProxy) ProxySource {
	singleGateway := len(baseProxies) <= 1

	return func(ctx context.Context) (*ProxyLease, error) {
		if pm == nil {
			return nil, nil
		}

		country := Geo.Unknown
		if Geo.ActiveApplyGeo && pm.IsGeoMode() {
			cc := strings.ToUpper(strings.TrimSpace(string(Geo.CountryFromContext(ctx))))
			if Geo.IsValidISOCountry(cc) {
				country = Geo.CountryCode(cc)
				pm.EnsurePool(country, baseProxies)
			}
		}

		node, err := pm.Acquire(ctx, country)
		if err != nil && !country.IsUnknown() {
			node, err = pm.Acquire(ctx, Geo.Unknown)
		}
		if err != nil {
			return nil, err
		}
		if node == nil {
			return nil, Geo.ErrNoProxiesAvailable
		}

		entry := proxyNodeToEntry(node)
		var once sync.Once
		return &ProxyLease{
			Entry: entry,
			Release: func(relErr error) {
				once.Do(func() {
					if singleGateway {
						// En gateway Ãºnico rotativo no cuarentenar el endpoint compartido;
						// Session.RotateProxy regenera el stickyID para obtener una nueva IP.
						pm.Release(node, nil)
						return
					}
					pm.Release(node, relErr)
				})
			},
		}, nil
	}
}

func proxyNodeToEntry(node *Geo.ProxyNode) Entry {
	if node.Resolved != "" {
		if p, err := Geo.ParseProxy(node.Resolved); err == nil {
			return Entry{
				Host: p.Host,
				Port: p.Port,
				User: p.Username,
				Pass: p.Password,
			}
		}
	}
	return Entry{
		Host: node.Parsed.Host,
		Port: node.Parsed.Port,
		User: node.Parsed.Username,
		Pass: node.Parsed.Password,
	}
}

// ConfigureProxyOptions configura GeoRouter/ProxyManager + ModeSticky para
// Session / workers.Pool a partir de proxyList y proxyType.
//
// Si proxyList estÃ¡ vacÃ­o devuelve opciones vacÃ­as (conexiÃ³n directa) y cleanup no-op.
// Cuando hay proxies:
//   - Detecta automÃ¡ticamente el formato del proveedor en proxyList si trae tag regional,
//     o usa Geo.ActiveProviderConfig en caso contrario.
//   - Conecta NewGeoProxySource y WithGeoRouting(Geo.ActiveApplyGeo, providerCfg).
//   - Si cfg.Proxy.Mode == parametros.ModeSticky y StickySessionLength <= 0, fija longitud 6.
func ConfigureProxyOptions(cfg *parametros.Config, proxyList []string, proxyType string) ([]SessionOption, func(), error) {
	noop := func() {}
	if cfg != nil && strings.TrimSpace(proxyType) != "" {
		pt := strings.ToLower(strings.TrimSpace(proxyType))
		switch pt {
		case "http", "https", "socks5":
			cfg.Proxy.ProxyType = pt
		}
	}

	var clean []string
	var parsed []Geo.ParsedProxy
	for _, raw := range proxyList {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		p, err := Geo.ParseProxy(raw)
		if err != nil {
			continue
		}
		clean = append(clean, raw)
		parsed = append(parsed, p)
	}

	if len(proxyList) == 0 {
		return nil, noop, nil
	}
	if len(clean) == 0 {
		return nil, noop, fmt.Errorf("%w: ninguno de los %d proxies es vÃ¡lido", ErrInvalidProxy, len(proxyList))
	}

	if cfg != nil && cfg.Proxy.Mode == parametros.ModeSticky && cfg.Proxy.StickySessionLength <= 0 {
		cfg.Proxy.StickySessionLength = 6
	}

	providerCfg := Geo.ActiveProviderConfig
	if detected, ok := Geo.DetectProviderFromProxies(clean); ok {
		providerCfg = detected
	}

	mgrCfg := Geo.DefaultManagerConfig()
	mgrCfg.AdaptProxyToComboIP = Geo.ActiveApplyGeo
	mgrCfg.AllowUnknownCountry = true

	pm, err := Geo.NewProxyManager(clean, providerCfg, nil, mgrCfg)
	if err != nil {
		return nil, noop, err
	}

	opts := []SessionOption{
		WithProxySource(NewGeoProxySource(pm, parsed)),
		WithGeoRouting(Geo.ActiveApplyGeo, providerCfg),
	}
	cleanup := func() {
		if pm != nil {
			pm.Close()
		}
	}
	return opts, cleanup, nil
}

// IsStickyGatewayBlocked permite comprobar rÃ¡pidamente errores recuperables de proxy.
func IsStickyGatewayBlocked(err error) bool {
	return errors.Is(err, Geo.ErrProxyPoolExhausted) || errors.Is(err, Geo.ErrProxyTimeout)
}
