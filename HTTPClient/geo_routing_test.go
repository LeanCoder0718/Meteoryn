package httpclient

import (
	"context"
	"testing"

	Geo "github.com/LeanCoder0718/Meteoryn/HTTPClient/Geo"
	parametros "github.com/LeanCoder0718/Meteoryn/HTTPClient/Parametros"
)

func TestSession_GeoRouting_RewritesProxyCountry(t *testing.T) {
	cfg := parametros.Default()
	cfg.Proxy.ProxyType = "http"

	s, err := NewSession(cfg,
		WithProxyRaw("network.67proxies.com:67:user_d690584460-country-US:dcad958de9fe37f8"),
		WithGeoRouting(true),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// LÃ­nea Hotmail Francia -> proxy debe cambiar a -country-FR
	ctx := Geo.WithCountry(context.Background(), "FR")
	if err := s.applyGeoCountry(ctx); err != nil {
		t.Fatal(err)
	}

	got := s.CurrentProxy().User
	want := "user_d690584460-country-FR"
	if got != want {
		t.Fatalf("proxy user = %q, want %q", got, want)
	}
	if pass := s.CurrentProxy().Pass; pass != "dcad958de9fe37f8" {
		t.Fatalf("proxy pass = %q, want intacta", pass)
	}
	if s.Stats().GeoSwitches != 1 {
		t.Fatalf("GeoSwitches = %d, want 1", s.Stats().GeoSwitches)
	}

	// Misma lÃ­nea siguiente paÃ­s -> reescribe de nuevo (FR -> DE)
	ctxDE := Geo.WithCountry(context.Background(), "DE")
	if err := s.applyGeoCountry(ctxDE); err != nil {
		t.Fatal(err)
	}
	got = s.CurrentProxy().User
	want = "user_d690584460-country-DE"
	if got != want {
		t.Fatalf("proxy user = %q, want %q", got, want)
	}

	// Sin paÃ­s en ctx -> no toca nada
	if err := s.applyGeoCountry(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := s.CurrentProxy().User; got != want {
		t.Fatalf("proxy user changed sin paÃ­s: %q", got)
	}

	// PaÃ­s desconocido -> no toca nada
	ctxXX := Geo.WithCountry(context.Background(), "XX")
	if err := s.applyGeoCountry(ctxXX); err != nil {
		t.Fatal(err)
	}
	if got := s.CurrentProxy().User; got != want {
		t.Fatalf("proxy user changed con XX: %q", got)
	}
}

func TestSession_GeoRouting_DisabledByDefault(t *testing.T) {
	cfg := parametros.Default()

	s, err := NewSession(cfg,
		WithProxyRaw("proxy.example.com:8080:user-country-US:pass"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	ctx := Geo.WithCountry(context.Background(), "FR")
	if err := s.applyGeoCountry(ctx); err != nil {
		t.Fatal(err)
	}
	if got := s.CurrentProxy().User; got != "user-country-US" {
		t.Fatalf("geo routing activo sin WithGeoRouting: %q", got)
	}
}

func TestSession_GeoRouting_NoTagUntouched(t *testing.T) {
	cfg := parametros.Default()

	s, err := NewSession(cfg,
		WithProxyRaw("proxy.example.com:8080:user_d690584460:pass"),
		WithGeoRouting(true),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	ctx := Geo.WithCountry(context.Background(), "FR")
	if err := s.applyGeoCountry(ctx); err != nil {
		t.Fatal(err)
	}
	if got := s.CurrentProxy().User; got != "user_d690584460" {
		t.Fatalf("username sin tag fue modificado: %q", got)
	}
	if s.Stats().GeoSwitches != 0 {
		t.Fatalf("GeoSwitches = %d, want 0", s.Stats().GeoSwitches)
	}
}


func TestSession_GeoRouting_ExplicitlyDisabled(t *testing.T) {
	cfg := parametros.Default()

	s, err := NewSession(cfg,
		WithProxyRaw("proxy.example.com:8080:user-country-US:pass"),
		WithGeoRouting(false),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	ctx := Geo.WithCountry(context.Background(), "FR")
	if err := s.applyGeoCountry(ctx); err != nil {
		t.Fatal(err)
	}
	if got := s.CurrentProxy().User; got != "user-country-US" {
		t.Fatalf("WithGeoRouting(false) modifico el proxy: %q", got)
	}
}

func TestSession_GeoRouting_GlobalKillSwitch(t *testing.T) {
	// Geo.ActiveApplyGeo = false es el equivalente a la "Opcion 4:
	// proxies directos" de GeoRoute/Universal: desactiva TODO el
	// geo-routing aunque la sesión lo haya pedido explícitamente.
	old := Geo.ActiveApplyGeo
	Geo.ActiveApplyGeo = false
	defer func() { Geo.ActiveApplyGeo = old }()

	cfg := parametros.Default()
	s, err := NewSession(cfg,
		WithProxyRaw("proxy.example.com:8080:user-country-US:pass"),
		WithGeoRouting(true),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	ctx := Geo.WithCountry(context.Background(), "FR")
	if err := s.applyGeoCountry(ctx); err != nil {
		t.Fatal(err)
	}
	if got := s.CurrentProxy().User; got != "user-country-US" {
		t.Fatalf("ActiveApplyGeo=false no desactivo geo routing: %q", got)
	}
}
