package protocol

// Valid reading statuses for personal library items.
const (
	StatusPlanToRead = "plan-to-read"
	StatusReading    = "reading"
	StatusCompleted  = "completed"
)

// IsValidLibraryStatus checks whether s is an allowed personal library status.
func IsValidLibraryStatus(s string) bool {
	switch s {
	case StatusPlanToRead, StatusReading, StatusCompleted:
		return true
	default:
		return false
	}
}

// --- HTTP REST DTOs ---

type RegisterRequest struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

type LoginRequest struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

type UserDTO struct {
	ID        int64  `json:"id"`
	Username  string `json:"username"`
	CreatedAt string `json:"created_at"`
}

type AuthResponse struct {
	Token string  `json:"token"`
	User  UserDTO `json:"user"`
}

type MangaDTO struct {
	ID            string   `json:"id"`
	Title         string   `json:"title"`
	Author        string   `json:"author"`
	Genres        []string `json:"genres"`
	Status        string   `json:"status"`
	TotalChapters int32    `json:"total_chapters"`
	Description   string   `json:"description"`
}

type SearchMangaResponse struct {
	Items []MangaDTO `json:"items"`
	Count int        `json:"count"`
}

type LibraryItemDTO struct {
	UserID         int64  `json:"user_id"`
	MangaID        string `json:"manga_id"`
	Status         string `json:"status"`
	CurrentChapter int32  `json:"current_chapter"`
	UpdatedAt      string `json:"updated_at"`
	Version        int64  `json:"version"`
}

type LibraryListResponse struct {
	Items []LibraryItemDTO `json:"items"`
	Count int              `json:"count"`
}

type AddLibraryRequest struct {
	MangaID string `json:"manga_id"`
	Status  string `json:"status"`
}

type UpdateProgressRequest struct {
	CurrentChapter  int32  `json:"current_chapter"`
	Status          string `json:"status,omitempty"`
	ExpectedVersion int64  `json:"expected_version,omitempty"`
}

type ReleaseChapterRequest struct {
	TotalChapters int32 `json:"total_chapters"`
}

type ReleaseChapterResponse struct {
	Manga            MangaDTO `json:"manga"`
	PreviousChapters int32    `json:"previous_chapters"`
	UDPSent          int      `json:"udp_sent"`
	UDPFailed        int      `json:"udp_failed"`
	CacheInvalidated bool     `json:"cache_invalidated"`
}

type HealthResponse struct {
	Status             string  `json:"status"`
	Catalog            string  `json:"catalog"`
	CatalogRTTMs       float64 `json:"catalog_rtt_ms"`
	Redis              string  `json:"redis"`
	TCPActiveSessions  int     `json:"tcp_active_sessions"`
	TCPEventsPushed    int64   `json:"tcp_events_pushed"`
	TCPSlowDrops       int64   `json:"tcp_slow_drops"`
	UDPSubscribers     int     `json:"udp_subscribers"`
	UDPDatagramsSent   int64   `json:"udp_datagrams_sent"`
	UDPSendErrors      int64   `json:"udp_send_errors"`
	WSActiveRooms      int     `json:"ws_active_rooms"`
	WSActiveClients    int     `json:"ws_active_clients"`
	WSBroadcasts       int64   `json:"ws_broadcasts"`
	CacheHits          int64   `json:"cache_hits"`
	CacheMisses        int64   `json:"cache_misses"`
	CacheBypasses      int64   `json:"cache_bypasses"`
	CacheInvalidations int64   `json:"cache_invalidations"`
}

type ErrorResponse struct {
	Error string `json:"error"`
}

// --- TCP NDJSON Wire Contract (one JSON object per newline) ---

const (
	TCPTypeAuth            = "auth"
	TCPTypeAuthOK          = "auth_ok"
	TCPTypeAuthError       = "auth_error"
	TCPTypeProgressUpdated = "progress_updated"
	TCPTypePing            = "ping"
	TCPTypePong            = "pong"
	TCPTypeError           = "error"
)

type TCPMessage struct {
	Type      string `json:"type"`
	Token     string `json:"token,omitempty"`
	SessionID string `json:"session_id,omitempty"`
	UserID    int64  `json:"user_id,omitempty"`
	MangaID   string `json:"manga_id,omitempty"`
	Chapter   int32  `json:"chapter,omitempty"`
	Status    string `json:"status,omitempty"`
	Version   int64  `json:"version,omitempty"`
	UpdatedAt string `json:"updated_at,omitempty"`
	Message   string `json:"message,omitempty"`
}

// --- UDP Datagram Wire Contract (one JSON object per datagram) ---

const (
	UDPTypeSubscribe    = "subscribe"
	UDPTypeSubscribed   = "subscribed"
	UDPTypeUnsubscribe  = "unsubscribe"
	UDPTypeUnsubscribed = "unsubscribed"
	UDPTypeHeartbeat    = "heartbeat"
	UDPTypeNewChapter   = "new_chapter"
	UDPTypeError        = "error"
)

type UDPMessage struct {
	Type       string `json:"type"`
	Token      string `json:"token,omitempty"`
	MangaID    string `json:"manga_id,omitempty"`
	Title      string `json:"title,omitempty"`
	Chapter    int32  `json:"chapter,omitempty"`
	ReleasedAt string `json:"released_at,omitempty"`
	Message    string `json:"message,omitempty"`
}

// --- WebSocket Wire Contract ---

const (
	WSTypeJoin   = "join"
	WSTypeChat   = "chat"
	WSTypeSystem = "system"
	WSTypeError  = "error"
)

type WSMessage struct {
	Type      string `json:"type"`
	Room      string `json:"room,omitempty"`
	Sender    string `json:"sender,omitempty"`
	Text      string `json:"text,omitempty"`
	Timestamp string `json:"timestamp,omitempty"`
	Message   string `json:"message,omitempty"`
}
