package catalog

import (
	"context"
	"errors"
	"log"
	"time"

	catalogv1 "mangahub/gen/catalog/v1"
	"mangahub/internal/protocol"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Server implements catalogv1.CatalogServiceServer backed by SQLiteStore.
type Server struct {
	catalogv1.UnimplementedCatalogServiceServer
	store *SQLiteStore
}

// NewServer constructs a gRPC CatalogServiceServer.
func NewServer(store *SQLiteStore) *Server {
	return &Server{store: store}
}

func (s *Server) SearchManga(ctx context.Context, req *catalogv1.SearchMangaRequest) (*catalogv1.SearchMangaResponse, error) {
	start := time.Now()
	if err := ctx.Err(); err != nil {
		return nil, mapContextErr(err)
	}

	items, err := s.store.Search(ctx, req.GetQuery(), req.GetLimit())
	if err != nil {
		st := mapStoreErr(err)
		log.Printf("[gRPC] SearchManga query=%q err=%v dur=%s", req.GetQuery(), st, time.Since(start))
		return nil, st
	}

	pbItems := make([]*catalogv1.Manga, 0, len(items))
	for _, m := range items {
		pbItems = append(pbItems, toProtoManga(m))
	}
	log.Printf("[gRPC] SearchManga query=%q count=%d dur=%s", req.GetQuery(), len(pbItems), time.Since(start))
	return &catalogv1.SearchMangaResponse{Manga: pbItems}, nil
}

func (s *Server) GetManga(ctx context.Context, req *catalogv1.GetMangaRequest) (*catalogv1.GetMangaResponse, error) {
	start := time.Now()
	if err := ctx.Err(); err != nil {
		return nil, mapContextErr(err)
	}

	m, err := s.store.GetByID(ctx, req.GetId())
	if err != nil {
		st := mapStoreErr(err)
		log.Printf("[gRPC] GetManga id=%q err=%v dur=%s", req.GetId(), st, time.Since(start))
		return nil, st
	}

	log.Printf("[gRPC] GetManga id=%q chapters=%d dur=%s", m.ID, m.TotalChapters, time.Since(start))
	return &catalogv1.GetMangaResponse{Manga: toProtoManga(m)}, nil
}

func (s *Server) UpdateChapters(ctx context.Context, req *catalogv1.UpdateChaptersRequest) (*catalogv1.UpdateChaptersResponse, error) {
	start := time.Now()
	if err := ctx.Err(); err != nil {
		return nil, mapContextErr(err)
	}

	updated, prev, err := s.store.UpdateChapters(ctx, req.GetId(), req.GetTotalChapters())
	if err != nil {
		st := mapStoreErr(err)
		log.Printf("[gRPC] UpdateChapters id=%q target=%d err=%v dur=%s", req.GetId(), req.GetTotalChapters(), st, time.Since(start))
		return nil, st
	}

	log.Printf("[gRPC] UpdateChapters id=%q prev=%d new=%d dur=%s", updated.ID, prev, updated.TotalChapters, time.Since(start))
	return &catalogv1.UpdateChaptersResponse{
		Manga:            toProtoManga(updated),
		PreviousChapters: prev,
	}, nil
}

func toProtoManga(m protocol.MangaDTO) *catalogv1.Manga {
	return &catalogv1.Manga{
		Id:            m.ID,
		Title:         m.Title,
		Author:        m.Author,
		Genres:        append([]string(nil), m.Genres...),
		Status:        m.Status,
		TotalChapters: m.TotalChapters,
		Description:   m.Description,
	}
}

func mapContextErr(err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return status.Error(codes.DeadlineExceeded, "catalog request deadline exceeded")
	}
	if errors.Is(err, context.Canceled) {
		return status.Error(codes.Canceled, "catalog request canceled")
	}
	return status.Error(codes.Internal, err.Error())
}

func mapStoreErr(err error) error {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, "catalog query deadline exceeded")
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, "catalog query canceled")
	case errors.Is(err, ErrInvalidArgument):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, ErrNotFound):
		return status.Error(codes.NotFound, "manga not found")
	default:
		return status.Error(codes.Internal, "internal catalog error")
	}
}
