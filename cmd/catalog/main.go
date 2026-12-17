package main

import (
	"context"
	"log"
	"net"
	"os/signal"
	"syscall"
	"time"

	catalogv1 "mangahub/gen/catalog/v1"
	"mangahub/internal/catalog"
	"mangahub/internal/config"

	"google.golang.org/grpc"
)

func main() {
	cfg := config.Load()

	store, err := catalog.OpenSQLite(cfg.CatalogDBPath)
	if err != nil {
		log.Fatalf("open catalog sqlite: %v", err)
	}
	defer store.Close()

	seedCtx, seedCancel := context.WithTimeout(context.Background(), 10*time.Second)
	seeded, err := store.SeedIfEmpty(seedCtx, cfg.CatalogSeedPath)
	seedCancel()
	if err != nil {
		log.Fatalf("seed catalog: %v", err)
	}
	if seeded > 0 {
		log.Printf("Seeded %d manga records from %s", seeded, cfg.CatalogSeedPath)
	}

	lis, err := net.Listen("tcp", cfg.CatalogGRPCAddr)
	if err != nil {
		log.Fatalf("listen gRPC %s: %v", cfg.CatalogGRPCAddr, err)
	}

	grpcServer := grpc.NewServer()
	catalogv1.RegisterCatalogServiceServer(grpcServer, catalog.NewServer(store))

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		log.Printf("MangaHub Catalog gRPC Service listening on %s (db=%s)", cfg.CatalogGRPCAddr, cfg.CatalogDBPath)
		if err := grpcServer.Serve(lis); err != nil {
			log.Printf("gRPC serve stopped: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("Shutting down Catalog gRPC Service...")
	done := make(chan struct{})
	go func() {
		grpcServer.GracefulStop()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		grpcServer.Stop()
	}
	log.Println("Catalog gRPC Service stopped.")
}
