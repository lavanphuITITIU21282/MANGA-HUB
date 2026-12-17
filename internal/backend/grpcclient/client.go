package grpcclient

import (
	"context"
	"errors"
	"fmt"
	"time"

	catalogv1 "mangahub/gen/catalog/v1"
	"mangahub/internal/protocol"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

var (
	ErrNotFound           = errors.New("manga not found")
	ErrInvalidArgument    = errors.New("invalid catalog request")
	ErrCatalogUnavailable = errors.New("catalog service unavailable")
)

// Client wraps CatalogServiceClient with bounded per-RPC deadlines and domain error mapping.
type Client struct {
	conn    *grpc.ClientConn
	rpc     catalogv1.CatalogServiceClient
	timeout time.Duration
}

// Dial creates a gRPC client handle targeting the independent CatalogService process.
func Dial(addr string, timeout time.Duration) (*Client, error) {
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	conn, err := grpc.NewClient(
		addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff: backoff.Config{
				BaseDelay:  100 * time.Millisecond,
				Multiplier: 1.5,
				Jitter:     0.2,
				MaxDelay:   2 * time.Second,
			},
			MinConnectTimeout: 500 * time.Millisecond,
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("create catalog grpc client: %w", err)
	}
	return &Client{
		conn:    conn,
		rpc:     catalogv1.NewCatalogServiceClient(conn),
		timeout: timeout,
	}, nil
}

// Close closes the underlying gRPC client connection.
func (c *Client) Close() error {
	if c.conn == nil {
		return nil
	}
	return c.conn.Close()
}

// SearchManga queries the gRPC catalog with a bounded deadline.
func (c *Client) SearchManga(ctx context.Context, query string, limit int32) ([]protocol.MangaDTO, error) {
	rpcCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	resp, err := c.rpc.SearchManga(rpcCtx, &catalogv1.SearchMangaRequest{
		Query: query,
		Limit: limit,
	})
	if err != nil {
		return nil, mapGRPCError(err)
	}

	items := make([]protocol.MangaDTO, 0, len(resp.GetManga()))
	for _, m := range resp.GetManga() {
		items = append(items, fromProtoManga(m))
	}
	return items, nil
}

// GetManga retrieves a single manga record from the gRPC catalog with a bounded deadline.
func (c *Client) GetManga(ctx context.Context, id string) (protocol.MangaDTO, error) {
	rpcCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	resp, err := c.rpc.GetManga(rpcCtx, &catalogv1.GetMangaRequest{Id: id})
	if err != nil {
		return protocol.MangaDTO{}, mapGRPCError(err)
	}
	if resp.GetManga() == nil {
		return protocol.MangaDTO{}, ErrNotFound
	}
	return fromProtoManga(resp.GetManga()), nil
}

// UpdateChapters asks the gRPC catalog to advance total_chapters for a manga.
func (c *Client) UpdateChapters(ctx context.Context, id string, totalChapters int32) (protocol.MangaDTO, int32, error) {
	rpcCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	resp, err := c.rpc.UpdateChapters(rpcCtx, &catalogv1.UpdateChaptersRequest{
		Id:            id,
		TotalChapters: totalChapters,
	})
	if err != nil {
		return protocol.MangaDTO{}, 0, mapGRPCError(err)
	}
	return fromProtoManga(resp.GetManga()), resp.GetPreviousChapters(), nil
}

// Ping checks catalog reachability with a short bounded SearchManga call.
func (c *Client) Ping(ctx context.Context) error {
	rpcCtx, cancel := context.WithTimeout(ctx, 800*time.Millisecond)
	defer cancel()
	_, err := c.rpc.SearchManga(rpcCtx, &catalogv1.SearchMangaRequest{Limit: 1})
	if err != nil {
		return mapGRPCError(err)
	}
	return nil
}

func fromProtoManga(m *catalogv1.Manga) protocol.MangaDTO {
	return protocol.MangaDTO{
		ID:            m.GetId(),
		Title:         m.GetTitle(),
		Author:        m.GetAuthor(),
		Genres:        append([]string(nil), m.GetGenres()...),
		Status:        m.GetStatus(),
		TotalChapters: m.GetTotalChapters(),
		Description:   m.GetDescription(),
	}
}

func mapGRPCError(err error) error {
	st, ok := status.FromError(err)
	if !ok {
		return fmt.Errorf("%w: %v", ErrCatalogUnavailable, err)
	}
	switch st.Code() {
	case codes.NotFound:
		return ErrNotFound
	case codes.InvalidArgument:
		return fmt.Errorf("%w: %s", ErrInvalidArgument, st.Message())
	case codes.Unavailable, codes.DeadlineExceeded:
		return fmt.Errorf("%w: %s", ErrCatalogUnavailable, st.Message())
	default:
		return fmt.Errorf("%w: %s (%s)", ErrCatalogUnavailable, st.Message(), st.Code())
	}
}
