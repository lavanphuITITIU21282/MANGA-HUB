package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"mangahub/internal/backend/auth"
	"mangahub/internal/backend/cache"
	"mangahub/internal/backend/grpcclient"
	"mangahub/internal/backend/httpapi"
	"mangahub/internal/backend/store"
	"mangahub/internal/backend/tcp"
	"mangahub/internal/backend/udp"
	"mangahub/internal/backend/ws"
	"mangahub/internal/config"
)

func main() {
	cfg := config.Load()

	dbStore, err := store.OpenSQLite(cfg.BackendDBPath)
	if err != nil {
		log.Fatalf("open backend sqlite: %v", err)
	}
	defer dbStore.Close()

	catalogClient, err := grpcclient.Dial(cfg.CatalogGRPCAddr, cfg.GRPCTimeout)
	if err != nil {
		log.Fatalf("dial catalog grpc %s: %v", cfg.CatalogGRPCAddr, err)
	}
	defer catalogClient.Close()

	mangaCache := cache.NewMangaCache(cfg.RedisAddr, cfg.RedisTTL)
	defer mangaCache.Close()

	authMgr := auth.NewManager(cfg.JWTSecret, 24*time.Hour)
	tcpHub := tcp.NewHub(cfg.TCPAddr, authMgr)
	udpServer := udp.NewServer(cfg.UDPAddr, authMgr)
	wsHub := ws.NewHub(authMgr)

	if err := tcpHub.Listen(); err != nil {
		log.Fatalf("bind tcp hub: %v", err)
	}
	if err := udpServer.Listen(); err != nil {
		log.Fatalf("bind udp server: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go wsHub.Run(ctx)
	go func() {
		if err := tcpHub.Serve(ctx); err != nil {
			log.Printf("TCP hub stopped: %v", err)
		}
	}()
	go func() {
		if err := udpServer.Serve(ctx); err != nil {
			log.Printf("UDP server stopped: %v", err)
		}
	}()

	router := httpapi.NewRouter(httpapi.Dependencies{
		Store:       dbStore,
		Auth:        authMgr,
		Catalog:     catalogClient,
		Cache:       mangaCache,
		TCPHub:      tcpHub,
		UDPServer:   udpServer,
		WSHub:       wsHub,
		AdminAPIKey: cfg.AdminAPIKey,
	})

	srv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           router,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	go func() {
		log.Printf(
			"MangaHub Backend listening: HTTP+WS=%s TCP=%s UDP=%s gRPC->%s Redis=%s",
			cfg.HTTPAddr, cfg.TCPAddr, cfg.UDPAddr, cfg.CatalogGRPCAddr, cfg.RedisAddr,
		)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("HTTP server error: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("Shutting down MangaHub Backend...")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	_ = tcpHub.Close()
	_ = udpServer.Close()
	log.Println("MangaHub Backend stopped.")
}
