package geo

import (
	"strings"
	"testing"
)

func TestAssignForSession_Standard(t *testing.T) {
	engine, err := NewProxyAssignmentEngineSticky(
		[]string{"proxy.example.com:8080:user_d690584460-country-US:pass123"},
		NewTemplateProvider(BrightDataProviderConfig()),
		StickyConfig{Enabled: true, SessionLength: 5},
	)
	if err != nil {
		t.Fatal(err)
	}

	out, err := engine.AssignForSession("US", NewStickyID())
	if err != nil {
		t.Fatal(err)
	}

	p, err := ParseProxy(out)
	if err != nil {
		t.Fatalf("proxy resultante no parsea: %v\n%s", err, out)
	}
	if p.Username == "" || p.Password != "pass123" {
		t.Fatalf("credenciales rotas: user=%q pass=%q", p.Username, p.Password)
	}
	if !strings.Contains(p.Username, "-session-") {
		t.Fatalf("username sin -session-: %q", p.Username)
	}
}

func TestAssignForSession_Disabled(t *testing.T) {
	engine, err := NewProxyAssignmentEngineSticky(
		[]string{"proxy.example.com:8080:user-country-US:pass"},
		NewTemplateProvider(BrightDataProviderConfig()),
		StickyConfig{Enabled: false},
	)
	if err != nil {
		t.Fatal(err)
	}

	out, err := engine.AssignForSession("US", NewStickyID())
	if err != nil {
		t.Fatal(err)
	}
	p, _ := ParseProxy(out)
	if strings.Contains(p.Username, "session") {
		t.Fatalf("sticky deshabilitado no debe inyectar session: %q", p.Username)
	}
}

func TestProxyManagerAcquireForSession(t *testing.T) {
	cfg := DefaultManagerConfig()
	cfg.Sticky = StickyConfig{Enabled: true, SessionLength: 5}

	pm, err := NewProxyManager(
		[]string{"gw.example.com:8080:user__cr.us:pass"},
		DefaultCRProviderConfig(),
		[]CountryCode{"US"},
		cfg,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer pm.Close()

	node, proxyStr, err := pm.AcquireForSession(t.Context(), "US", NewStickyID())
	if err != nil {
		t.Fatal(err)
	}
	if node == nil {
		t.Fatal("node nil")
	}
	if proxyStr == "" {
		t.Fatal("proxyStr vacío con sticky habilitado")
	}

	p, err := ParseProxy(proxyStr)
	if err != nil {
		t.Fatalf("proxyStr no parsea: %v", err)
	}
	if !strings.Contains(p.Username, ";sessid.") {
		t.Fatalf("username sin ;sessid.: %q", p.Username)
	}
}

func TestProxyManagerAcquireForSession_NoSticky(t *testing.T) {
	cfg := DefaultManagerConfig()

	pm, err := NewProxyManager(
		[]string{"gw.example.com:8080:user__cr.us:pass"},
		DefaultCRProviderConfig(),
		[]CountryCode{"US"},
		cfg,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer pm.Close()

	node, proxyStr, err := pm.AcquireForSession(t.Context(), "US", NewStickyID())
	if err != nil {
		t.Fatal(err)
	}
	if node == nil {
		t.Fatal("node nil")
	}
	if proxyStr != "" {
		t.Fatalf("sin sticky, proxyStr debe ser vacío, got %q", proxyStr)
	}
}

func TestGeoShortStickyToken(t *testing.T) {
	tok := ShortStickyToken(NewStickyID(), 5)
	if len(tok) != 5 {
		t.Fatalf("len=%d", len(tok))
	}
	def := ShortStickyToken(NewStickyID(), 0)
	if len(def) != DefaultStickySessionLength {
		t.Fatalf("default len=%d", len(def))
	}
}
