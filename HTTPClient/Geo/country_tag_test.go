package geo

import "testing"

func TestSetCountryInUsername(t *testing.T) {
	cases := []struct {
		name    string
		user    string
		country string
		want    string
		wantOK  bool
	}{
		{"country upper", "user_d690584460-country-US:dcad958de9fe37f8", "FR", "user_d690584460-country-FR:dcad958de9fe37f8", true},
		{"country lower preserved", "user-country-us", "FR", "user-country-fr", true},
		{"same country", "user-country-US", "US", "user-country-US", true},
		{"dataimpulse cr", "user__cr.us", "BR", "user__cr.br", true},
		{"oxylabs cc", "customer-user-cc-es", "MX", "customer-user-cc-mx", true},
		{"iproyal underscore", "user_country-pe", "CL", "user_country-cl", true},
		{"711 zone custom", "USER368076-zone-custom-region-MX", "ES", "USER368076-zone-custom-region-ES", true},
		{"with session token", "user-country-US-session-abc123", "DE", "user-country-DE-session-abc123", true},
		{"no tag", "user_d690584460:dcad958de9fe37f8", "FR", "user_d690584460:dcad958de9fe37f8", false},
		{"empty user", "", "FR", "", false},
		{"invalid country", "user-country-US", "XX", "user-country-US", false},
		{"ANY rejected", "user-country-US", "ANY", "user-country-US", false},
		{"session not false positive", "user-session-abc123", "FR", "user-session-abc123", false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := SetCountryInUsername(tc.user, tc.country)
			if ok != tc.wantOK {
				t.Fatalf("ok = %v, want %v (got %q)", ok, tc.wantOK, got)
			}
			if got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}
