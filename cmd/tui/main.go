package main

import (
	"flag"
	"fmt"
	"log"
	"strings"

	"mangahub/internal/config"
	"mangahub/internal/tui"
)

func main() {
	cfg := config.Load()

	var host string
	flag.StringVar(&host, "host", "", "Backend host/IP shortcut (sets http, tcp, udp, ws)")
	flag.StringVar(&cfg.BackendHTTPURL, "http", cfg.BackendHTTPURL, "Backend HTTP base URL")
	flag.StringVar(&cfg.BackendTCPAddr, "tcp", cfg.BackendTCPAddr, "Backend TCP hub address")
	flag.StringVar(&cfg.BackendUDPAddr, "udp", cfg.BackendUDPAddr, "Backend UDP server address")
	flag.StringVar(&cfg.BackendWSURL, "ws", cfg.BackendWSURL, "Backend WebSocket URL")
	flag.Parse()

	explicit := make(map[string]bool)
	flag.Visit(func(f *flag.Flag) {
		explicit[f.Name] = true
	})
	cfg = applyHostShortcut(cfg, host, explicit)

	app := tui.NewApp(cfg)
	if err := app.Run(); err != nil {
		log.Fatalf("TUI exited with error: %v", err)
	}
}

func applyHostShortcut(cfg config.Config, host string, explicit map[string]bool) config.Config {
	cleanHost := strings.TrimSpace(host)
	cleanHost = strings.TrimPrefix(cleanHost, "http://")
	cleanHost = strings.TrimPrefix(cleanHost, "https://")
	cleanHost = strings.TrimRight(cleanHost, "/")
	if cleanHost == "" {
		return cfg
	}

	if !explicit["http"] {
		cfg.BackendHTTPURL = fmt.Sprintf("http://%s:8080", cleanHost)
	}
	if !explicit["tcp"] {
		cfg.BackendTCPAddr = fmt.Sprintf("%s:9090", cleanHost)
	}
	if !explicit["udp"] {
		cfg.BackendUDPAddr = fmt.Sprintf("%s:9091", cleanHost)
	}
	if !explicit["ws"] {
		cfg.BackendWSURL = fmt.Sprintf("ws://%s:8080/ws", cleanHost)
	}
	return cfg
}
