package main

import (
	"testing"

	"mangahub/internal/config"
)

func TestApplyHostShortcut(t *testing.T) {
	base := config.Load()

	got := applyHostShortcut(base, "192.168.110.218", map[string]bool{"host": true})
	if got.BackendHTTPURL != "http://192.168.110.218:8080" ||
		got.BackendTCPAddr != "192.168.110.218:9090" ||
		got.BackendUDPAddr != "192.168.110.218:9091" ||
		got.BackendWSURL != "ws://192.168.110.218:8080/ws" {
		t.Fatalf("unexpected endpoints from -host: %+v", got)
	}

	// Explicit endpoint flags must still take precedence over -host.
	custom := base
	custom.BackendTCPAddr = "192.168.110.218:9999"
	got2 := applyHostShortcut(custom, "http://192.168.110.218/", map[string]bool{"host": true, "tcp": true})
	if got2.BackendTCPAddr != "192.168.110.218:9999" || got2.BackendHTTPURL != "http://192.168.110.218:8080" {
		t.Fatalf("explicit flag override broken: %+v", got2)
	}
}
