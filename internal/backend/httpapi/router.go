package httpapi

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"mangahub/internal/backend/auth"
	"mangahub/internal/backend/cache"
	"mangahub/internal/backend/grpcclient"
	"mangahub/internal/backend/store"
	"mangahub/internal/backend/tcp"
	"mangahub/internal/backend/udp"
	"mangahub/internal/backend/ws"
	"mangahub/internal/protocol"

	"github.com/gin-gonic/gin"
)

// CatalogClient abstracts the gRPC catalog dependency for the HTTP layer.
type CatalogClient interface {
	SearchManga(ctx context.Context, query string, limit int32) ([]protocol.MangaDTO, error)
	GetManga(ctx context.Context, id string) (protocol.MangaDTO, error)
	UpdateChapters(ctx context.Context, id string, totalChapters int32) (protocol.MangaDTO, int32, error)
	Ping(ctx context.Context) error
}

// Dependencies groups all backend subsystems wired into the Gin router.
type Dependencies struct {
	Store       *store.SQLiteStore
	Auth        *auth.Manager
	Catalog     CatalogClient
	Cache       *cache.MangaCache
	TCPHub      *tcp.Hub
	UDPServer   *udp.Server
	WSHub       *ws.Hub
	AdminAPIKey string
}

// NewRouter builds the Gin engine with all MangaHub REST and WebSocket routes.
func NewRouter(deps Dependencies) *gin.Engine {
	r := gin.New()
	r.Use(gin.Logger(), gin.Recovery())

	r.GET("/api/health", func(c *gin.Context) {
		catalogStatus := "up"
		t0 := time.Now()
		if err := deps.Catalog.Ping(c.Request.Context()); err != nil {
			catalogStatus = "down"
		}
		rttMs := float64(time.Since(t0).Microseconds()) / 1000.0

		redisStatus := "up"
		var cStats cache.Stats
		if deps.Cache == nil {
			redisStatus = "disabled"
		} else {
			cStats = deps.Cache.Stats()
			if err := deps.Cache.Ping(c.Request.Context()); err != nil {
				redisStatus = "unavailable"
			}
		}

		var tcpSess int
		var tcpPushed, tcpDrops int64
		if deps.TCPHub != nil {
			tcpSess, tcpPushed, tcpDrops = deps.TCPHub.Stats()
		}

		var udpSubs int
		var udpSent, udpErrs int64
		if deps.UDPServer != nil {
			udpSubs, udpSent, udpErrs = deps.UDPServer.Stats()
		}

		var wsRooms, wsClients int
		var wsBcasts int64
		if deps.WSHub != nil {
			wsRooms, wsClients, wsBcasts = deps.WSHub.Stats()
		}

		c.JSON(http.StatusOK, protocol.HealthResponse{
			Status:             "ok",
			Catalog:            catalogStatus,
			CatalogRTTMs:       rttMs,
			Redis:              redisStatus,
			TCPActiveSessions:  tcpSess,
			TCPEventsPushed:    tcpPushed,
			TCPSlowDrops:       tcpDrops,
			UDPSubscribers:     udpSubs,
			UDPDatagramsSent:   udpSent,
			UDPSendErrors:      udpErrs,
			WSActiveRooms:      wsRooms,
			WSActiveClients:    wsClients,
			WSBroadcasts:       wsBcasts,
			CacheHits:          cStats.Hits,
			CacheMisses:        cStats.Misses,
			CacheBypasses:      cStats.Bypasses,
			CacheInvalidations: cStats.Invalidations,
		})
	})

	api := r.Group("/api")
	{
		authGroup := api.Group("/auth")
		{
			authGroup.POST("/register", func(c *gin.Context) {
				var req protocol.RegisterRequest
				if err := c.ShouldBindJSON(&req); err != nil {
					c.JSON(http.StatusBadRequest, protocol.ErrorResponse{Error: "invalid JSON payload"})
					return
				}
				username := strings.TrimSpace(req.Username)
				if len(username) < 3 || len(username) > 32 || strings.ContainsAny(username, " \t\r\n") {
					c.JSON(http.StatusBadRequest, protocol.ErrorResponse{Error: "username must be 3-32 non-whitespace characters"})
					return
				}
				if len(req.Password) < 6 || len(req.Password) > 128 {
					c.JSON(http.StatusBadRequest, protocol.ErrorResponse{Error: "password must be 6-128 characters"})
					return
				}

				hash, err := auth.HashPassword(req.Password)
				if err != nil {
					c.JSON(http.StatusInternalServerError, protocol.ErrorResponse{Error: "failed to hash password"})
					return
				}

				user, err := deps.Store.CreateUser(c.Request.Context(), username, hash)
				if errors.Is(err, store.ErrConflict) {
					c.JSON(http.StatusConflict, protocol.ErrorResponse{Error: "username already exists"})
					return
				}
				if err != nil {
					c.JSON(http.StatusInternalServerError, protocol.ErrorResponse{Error: "failed to create user"})
					return
				}

				token, err := deps.Auth.IssueToken(user.ID, user.Username)
				if err != nil {
					c.JSON(http.StatusInternalServerError, protocol.ErrorResponse{Error: "failed to issue token"})
					return
				}
				c.JSON(http.StatusCreated, protocol.AuthResponse{
					Token: token,
					User: protocol.UserDTO{
						ID:        user.ID,
						Username:  user.Username,
						CreatedAt: user.CreatedAt,
					},
				})
			})

			authGroup.POST("/login", func(c *gin.Context) {
				var req protocol.LoginRequest
				if err := c.ShouldBindJSON(&req); err != nil {
					c.JSON(http.StatusBadRequest, protocol.ErrorResponse{Error: "invalid JSON payload"})
					return
				}
				username := strings.TrimSpace(req.Username)
				if username == "" || req.Password == "" {
					c.JSON(http.StatusBadRequest, protocol.ErrorResponse{Error: "username and password are required"})
					return
				}

				user, err := deps.Store.GetUserByUsername(c.Request.Context(), username)
				if errors.Is(err, store.ErrNotFound) {
					c.JSON(http.StatusUnauthorized, protocol.ErrorResponse{Error: "invalid username or password"})
					return
				}
				if err != nil {
					c.JSON(http.StatusInternalServerError, protocol.ErrorResponse{Error: "failed to query user"})
					return
				}
				if err := auth.CheckPassword(user.PasswordHash, req.Password); err != nil {
					c.JSON(http.StatusUnauthorized, protocol.ErrorResponse{Error: "invalid username or password"})
					return
				}

				token, err := deps.Auth.IssueToken(user.ID, user.Username)
				if err != nil {
					c.JSON(http.StatusInternalServerError, protocol.ErrorResponse{Error: "failed to issue token"})
					return
				}
				c.JSON(http.StatusOK, protocol.AuthResponse{
					Token: token,
					User: protocol.UserDTO{
						ID:        user.ID,
						Username:  user.Username,
						CreatedAt: user.CreatedAt,
					},
				})
			})
		}

		api.GET("/manga", func(c *gin.Context) {
			q := c.Query("q")
			items, err := deps.Catalog.SearchManga(c.Request.Context(), q, 50)
			if err != nil {
				writeCatalogError(c, err)
				return
			}
			c.JSON(http.StatusOK, protocol.SearchMangaResponse{
				Items: items,
				Count: len(items),
			})
		})

		api.GET("/manga/:id", func(c *gin.Context) {
			id := strings.TrimSpace(c.Param("id"))
			if id == "" {
				c.JSON(http.StatusBadRequest, protocol.ErrorResponse{Error: "manga id is required"})
				return
			}

			cacheStatus := cache.StatusBypass
			if deps.Cache != nil {
				var cached *protocol.MangaDTO
				cached, cacheStatus = deps.Cache.GetManga(c.Request.Context(), id)
				if cacheStatus == cache.StatusHit && cached != nil {
					c.Header("X-Cache", string(cache.StatusHit))
					c.JSON(http.StatusOK, cached)
					return
				}
			}

			manga, err := deps.Catalog.GetManga(c.Request.Context(), id)
			if err != nil {
				writeCatalogError(c, err)
				return
			}
			if deps.Cache != nil && cacheStatus == cache.StatusMiss {
				deps.Cache.SetManga(c.Request.Context(), manga)
			}
			c.Header("X-Cache", string(cacheStatus))
			c.JSON(http.StatusOK, manga)
		})

		libraryGroup := api.Group("/library")
		libraryGroup.Use(deps.Auth.RequireAuth())
		{
			libraryGroup.GET("", func(c *gin.Context) {
				userID, _ := auth.UserIDFromContext(c)
				items, err := deps.Store.ListLibrary(c.Request.Context(), userID)
				if err != nil {
					c.JSON(http.StatusInternalServerError, protocol.ErrorResponse{Error: "failed to list library"})
					return
				}
				c.JSON(http.StatusOK, protocol.LibraryListResponse{
					Items: items,
					Count: len(items),
				})
			})

			libraryGroup.POST("", func(c *gin.Context) {
				userID, _ := auth.UserIDFromContext(c)
				var req protocol.AddLibraryRequest
				if err := c.ShouldBindJSON(&req); err != nil {
					c.JSON(http.StatusBadRequest, protocol.ErrorResponse{Error: "invalid JSON payload"})
					return
				}
				mangaID := strings.TrimSpace(req.MangaID)
				if mangaID == "" {
					c.JSON(http.StatusBadRequest, protocol.ErrorResponse{Error: "manga_id is required"})
					return
				}
				statusVal := strings.TrimSpace(req.Status)
				if statusVal == "" {
					statusVal = protocol.StatusPlanToRead
				}
				if !protocol.IsValidLibraryStatus(statusVal) {
					c.JSON(http.StatusBadRequest, protocol.ErrorResponse{Error: "status must be plan-to-read, reading, or completed"})
					return
				}

				if _, err := deps.Catalog.GetManga(c.Request.Context(), mangaID); err != nil {
					writeCatalogError(c, err)
					return
				}

				item, err := deps.Store.AddLibraryItem(c.Request.Context(), userID, mangaID, statusVal)
				if errors.Is(err, store.ErrConflict) {
					c.JSON(http.StatusConflict, protocol.ErrorResponse{Error: "manga already exists in library"})
					return
				}
				if err != nil {
					c.JSON(http.StatusInternalServerError, protocol.ErrorResponse{Error: "failed to add library item"})
					return
				}
				c.JSON(http.StatusCreated, item)
			})

			libraryGroup.PUT("/:mangaId/progress", func(c *gin.Context) {
				userID, _ := auth.UserIDFromContext(c)
				mangaID := strings.TrimSpace(c.Param("mangaId"))
				if mangaID == "" {
					c.JSON(http.StatusBadRequest, protocol.ErrorResponse{Error: "mangaId is required"})
					return
				}

				var req protocol.UpdateProgressRequest
				if err := c.ShouldBindJSON(&req); err != nil {
					c.JSON(http.StatusBadRequest, protocol.ErrorResponse{Error: "invalid JSON payload"})
					return
				}
				if req.CurrentChapter < 0 {
					c.JSON(http.StatusBadRequest, protocol.ErrorResponse{Error: "current_chapter must be >= 0"})
					return
				}
				statusVal := strings.TrimSpace(req.Status)
				if statusVal != "" && !protocol.IsValidLibraryStatus(statusVal) {
					c.JSON(http.StatusBadRequest, protocol.ErrorResponse{Error: "status must be plan-to-read, reading, or completed"})
					return
				}

				manga, err := deps.Catalog.GetManga(c.Request.Context(), mangaID)
				if err != nil {
					writeCatalogError(c, err)
					return
				}
				if req.CurrentChapter > manga.TotalChapters {
					c.JSON(http.StatusBadRequest, protocol.ErrorResponse{
						Error: "current_chapter exceeds manga total_chapters",
					})
					return
				}

				updated, err := deps.Store.UpdateProgress(c.Request.Context(), userID, mangaID, req.CurrentChapter, statusVal, req.ExpectedVersion)
				if errors.Is(err, store.ErrNotFound) {
					c.JSON(http.StatusNotFound, protocol.ErrorResponse{Error: "manga not found in your library"})
					return
				}
				if errors.Is(err, store.ErrVersionConflict) {
					c.JSON(http.StatusConflict, protocol.ErrorResponse{Error: err.Error()})
					return
				}
				if errors.Is(err, store.ErrInvalid) {
					c.JSON(http.StatusBadRequest, protocol.ErrorResponse{Error: err.Error()})
					return
				}
				if err != nil {
					c.JSON(http.StatusInternalServerError, protocol.ErrorResponse{Error: "failed to update progress"})
					return
				}

				if deps.TCPHub != nil {
					excludeSession := strings.TrimSpace(c.GetHeader("X-Session-ID"))
					deps.TCPHub.PublishProgress(userID, excludeSession, protocol.TCPMessage{
						Type:      protocol.TCPTypeProgressUpdated,
						MangaID:   updated.MangaID,
						Chapter:   updated.CurrentChapter,
						Status:    updated.Status,
						Version:   updated.Version,
						UpdatedAt: updated.UpdatedAt,
					})
				}

				c.JSON(http.StatusOK, updated)
			})
		}

		adminGroup := api.Group("/admin")
		adminGroup.Use(auth.RequireAdmin(deps.AdminAPIKey))
		{
			adminGroup.POST("/manga/:id/release", func(c *gin.Context) {
				mangaID := strings.TrimSpace(c.Param("id"))
				if mangaID == "" {
					c.JSON(http.StatusBadRequest, protocol.ErrorResponse{Error: "manga id is required"})
					return
				}

				var req protocol.ReleaseChapterRequest
				if err := c.ShouldBindJSON(&req); err != nil && !errors.Is(err, io.EOF) {
					c.JSON(http.StatusBadRequest, protocol.ErrorResponse{Error: "invalid JSON payload"})
					return
				}
				if req.TotalChapters < 0 {
					c.JSON(http.StatusBadRequest, protocol.ErrorResponse{Error: "total_chapters must be >= 0"})
					return
				}
				targetChapters := req.TotalChapters
				if targetChapters == 0 {
					cur, err := deps.Catalog.GetManga(c.Request.Context(), mangaID)
					if err != nil {
						writeCatalogError(c, err)
						return
					}
					targetChapters = cur.TotalChapters + 1
				}

				updated, prev, err := deps.Catalog.UpdateChapters(c.Request.Context(), mangaID, targetChapters)
				if err != nil {
					writeCatalogError(c, err)
					return
				}

				invalidated := false
				if deps.Cache != nil {
					invalidated = deps.Cache.InvalidateManga(c.Request.Context(), updated.ID)
				}

				sent, failed := 0, 0
				if deps.UDPServer != nil {
					sent, failed = deps.UDPServer.BroadcastNewChapter(protocol.UDPMessage{
						Type:    protocol.UDPTypeNewChapter,
						MangaID: updated.ID,
						Title:   updated.Title,
						Chapter: updated.TotalChapters,
					})
				}

				c.JSON(http.StatusOK, protocol.ReleaseChapterResponse{
					Manga:            updated,
					PreviousChapters: prev,
					UDPSent:          sent,
					UDPFailed:        failed,
					CacheInvalidated: invalidated,
				})
			})
		}
	}

	if deps.WSHub != nil {
		r.GET("/ws", deps.WSHub.ServeWS)
	}

	return r
}

func writeCatalogError(c *gin.Context, err error) {
	switch {
	case errors.Is(err, grpcclient.ErrNotFound):
		c.JSON(http.StatusNotFound, protocol.ErrorResponse{Error: "manga not found"})
	case errors.Is(err, grpcclient.ErrInvalidArgument):
		c.JSON(http.StatusBadRequest, protocol.ErrorResponse{Error: err.Error()})
	case errors.Is(err, grpcclient.ErrCatalogUnavailable):
		c.JSON(http.StatusServiceUnavailable, protocol.ErrorResponse{Error: "catalog service unavailable"})
	default:
		c.JSON(http.StatusServiceUnavailable, protocol.ErrorResponse{Error: "catalog service error"})
	}
}
