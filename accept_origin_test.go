package nwws

import (
	"crypto/tls"
	"testing"
)

func TestDefaultOriginCheckPorts(t *testing.T) {
	tests := []struct {
		origin, host string
		want         bool
	}{
		{"https://a", "a:443", true},
		{"http://a:80", "a", true},
		{"https://a:8443", "a", false},
		{"https://A.Example", "a.example:443", true},
		{"HTTP://a.example:80", "A.EXAMPLE", true},
		{"wss://a", "a:443", true},
		{"ws://a:80", "a", true},
		{"http://a", "a:80", true},
		{"https://a:443", "a", true},
		{"https://a:443", "a:443", true},
		{"http://a", "a", true},
		{"https://a", "a", true},
		{"http://a:8080", "a:8080", true},
		{"http://[::1]:80", "[::1]", true},
		{"https://[::1]", "[::1]:443", true},
		{"http://a", "a:443", false},
		{"https://a", "a:80", false},
		{"http://a:8080", "a", false},
		{"http://a", "a:8080", false},
		{"https://a:8443", "a:443", false},
		{"https://b", "a:443", false},
		{"http://a:80", "b", false},
		{"null", "a", false},
		{"https://", "a", false},
	}
	for _, tt := range tests {
		t.Run(tt.origin+" for "+tt.host, func(t *testing.T) {
			r := newUpgradeRequest()
			r.Host = tt.host
			r.Header.Set("Origin", tt.origin)
			if got := sameOrigin(r); got != tt.want {
				t.Errorf("sameOrigin = %v, want %v", got, tt.want)
			}
			_, rej := checkRequest(r, nil)
			if (rej == nil) != tt.want {
				t.Errorf("checkRequest rejection %v, want accepted %v", rej, tt.want)
			}
		})
	}
}

// An Origin served over plain HTTP is a different origin from a page
// served over TLS on the same host, and may be an attacker's, as anyone
// on the path can change it. The default check rejects it for a request
// that arrived over TLS, directly or as a proxy that terminated TLS says.
// Nothing else changes: an https Origin behind a proxy that does not say
// so is still accepted, so a TLS-terminating proxy keeps working.
func TestDefaultOriginCheckScheme(t *testing.T) {
	tests := []struct {
		name   string
		origin string
		tls    bool
		header [2]string
		want   bool
	}{
		{"http page, TLS request", "http://a", true, [2]string{}, false},
		{"ws origin, TLS request", "ws://a", true, [2]string{}, false},
		{"https page, TLS request", "https://a", true, [2]string{}, true},
		{"http page, plain request", "http://a", false, [2]string{}, true},
		{"https page, plain request", "https://a", false, [2]string{}, true},
		{"http page, proxy says https", "http://a", false, [2]string{"X-Forwarded-Proto", "https"}, false},
		{"http page, proxy chain says https first", "http://a", false, [2]string{"X-Forwarded-Proto", "HTTPS, http"}, false},
		{"https page, proxy says https", "https://a", false, [2]string{"X-Forwarded-Proto", "https"}, true},
		{"http page, proxy says http", "http://a", false, [2]string{"X-Forwarded-Proto", "http"}, true},
		{"http page, Forwarded proto=https", "http://a", false, [2]string{"Forwarded", `for=192.0.2.1;proto=https;by="x"`}, false},
		{"https page, Forwarded proto=https", "https://a", false, [2]string{"Forwarded", "proto=https"}, true},
		{"http page, Forwarded proto=http", "http://a", false, [2]string{"Forwarded", "Proto=http"}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := newUpgradeRequest()
			r.Host = "a"
			r.Header.Set("Origin", tt.origin)
			if tt.tls {
				r.TLS = &tls.ConnectionState{}
			}
			if tt.header[0] != "" {
				r.Header.Set(tt.header[0], tt.header[1])
			}
			if got := sameOrigin(r); got != tt.want {
				t.Errorf("sameOrigin = %v, want %v", got, tt.want)
			}
		})
	}
}
