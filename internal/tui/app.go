package tui

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"mangahub/internal/config"
	"mangahub/internal/protocol"
	"mangahub/internal/tui/netclient"

	"github.com/gdamore/tcell/v2"
	"github.com/rivo/tview"
)

const (
	pageLogin         = "login"
	pageBrowser       = "browser"
	pageLibrary       = "library"
	pageChat          = "chat"
	pageNotifications = "notifications"
	pageStatus        = "status"
)

// App coordinates the tview UI event loop and background HTTP/TCP/UDP/WS clients.
type App struct {
	cfg       config.Config
	tviewApp  *tview.Application
	pages     *tview.Pages
	headerBar *tview.TextView
	footerBar *tview.TextView

	httpClient *netclient.HTTPClient
	tcpClient  *netclient.TCPClient
	udpClient  *netclient.UDPClient
	wsClient   *netclient.WSClient

	ctx       context.Context
	cancel    context.CancelFunc
	uiRunning atomic.Bool
	uiReady   chan struct{}

	stateMu       sync.Mutex
	activePage    string
	loggedIn      bool
	tcpConnected  bool
	tcpDetail     string
	udpSubscribed bool
	udpLocalAddr  string
	udpDetail     string
	wsConnected   bool
	wsRoom        string
	wsDetail      string
	unreadNotifs  int
	mangaList     []protocol.MangaDTO
	knownTotals   map[string]int32
	selectedManga *protocol.MangaDTO
	libraryItems  []protocol.LibraryItemDTO
	notifications []protocol.UDPMessage
	chatHistory   []string
	wireEvents    []string
	lastHealthMsg string

	// Login widgets
	loginUserInput *tview.InputField
	loginPassInput *tview.InputField
	loginStatus    *tview.TextView

	// Browser widgets
	searchInput     *tview.InputField
	mangaTable      *tview.Table
	coverImage      *tview.Image
	detailsView     *tview.TextView
	addStatusSelect *tview.DropDown
	addLibraryBtn   *tview.Button

	// Library widgets
	libraryTable    *tview.Table
	libMangaLabel   *tview.TextView
	libChapterInput *tview.InputField
	libStatusSelect *tview.DropDown
	libSaveBtn      *tview.Button
	selectedLibID   string

	// Chat widgets
	roomInput *tview.InputField
	chatView  *tview.TextView
	chatInput *tview.InputField

	// Notifications widgets
	notifStatusView *tview.TextView
	notifListView   *tview.TextView
	notifToggleBtn  *tview.Button

	// Status & Demo Lab widgets
	statusInfoView   *tview.TextView
	wireLogView      *tview.TextView
	adminMangaInput  *tview.InputField
	adminChapInput   *tview.InputField
	adminKeyInput    *tview.InputField
}

// NewApp constructs the MangaHub TUI application and wires all protocol clients.
func NewApp(cfg config.Config) *App {
	ctx, cancel := context.WithCancel(context.Background())

	a := &App{
		cfg:           cfg,
		tviewApp:      tview.NewApplication(),
		pages:         tview.NewPages(),
		headerBar:     tview.NewTextView().SetDynamicColors(true),
		footerBar:     tview.NewTextView().SetDynamicColors(true),
		httpClient:    netclient.NewHTTPClient(cfg.BackendHTTPURL),
		ctx:           ctx,
		cancel:        cancel,
		uiReady:       make(chan struct{}),
		activePage:    pageLogin,
		wsRoom:        "general",
		knownTotals:   make(map[string]int32),
		lastHealthMsg: "Press 'Probe /api/health' to measure live gRPC RTT & hub counters.",
	}

	a.httpClient.SetWireLogger(func(line string) {
		a.appendWireEvent("[yellow]" + tview.Escape(line) + "[-]")
	})
	a.tcpClient = netclient.NewTCPClient(cfg.BackendTCPAddr, a.handleTCPProgress, a.handleTCPStatus)
	a.udpClient = netclient.NewUDPClient(cfg.BackendUDPAddr, a.handleUDPChapter, a.handleUDPStatus)
	a.wsClient = netclient.NewWSClient(cfg.BackendWSURL, a.handleWSMessage, a.handleWSStatus)

	a.buildUI()
	return a
}

// Run starts the TUI event loop and cleans up network clients on exit.
func (a *App) Run() error {
	defer func() {
		a.uiRunning.Store(false)
		a.Shutdown()
	}()
	a.refreshHeader()
	a.setFooter("Welcome to MangaHub. Log in or register to start.")
	go func() {
		select {
		case <-a.uiReady:
			_ = a.udpClient.Start(a.ctx)
		case <-a.ctx.Done():
		}
	}()
	err := a.tviewApp.Run()
	a.uiRunning.Store(false)
	return err
}

func (a *App) queueDraw(fn func()) {
	if !a.uiRunning.Load() {
		return
	}
	a.tviewApp.QueueUpdateDraw(fn)
}

// Shutdown stops all network clients and cancels background goroutines.
func (a *App) Shutdown() {
	a.tcpClient.Stop()
	_ = a.udpClient.Unsubscribe()
	a.udpClient.Stop()
	a.wsClient.Stop()
	a.cancel()
}

func (a *App) buildUI() {
	a.headerBar.SetBackgroundColor(tcell.ColorDarkSlateGray)
	a.footerBar.SetBackgroundColor(tcell.ColorBlack)

	a.pages.AddPage(pageLogin, a.buildLoginPage(), true, true)
	a.pages.AddPage(pageBrowser, a.buildBrowserPage(), true, false)
	a.pages.AddPage(pageLibrary, a.buildLibraryPage(), true, false)
	a.pages.AddPage(pageChat, a.buildChatPage(), true, false)
	a.pages.AddPage(pageNotifications, a.buildNotificationsPage(), true, false)
	a.pages.AddPage(pageStatus, a.buildStatusPage(), true, false)

	root := tview.NewFlex().SetDirection(tview.FlexRow).
		AddItem(a.headerBar, 2, 0, false).
		AddItem(a.pages, 0, 1, true).
		AddItem(a.footerBar, 1, 0, false)

	a.tviewApp.SetRoot(root, true).EnableMouse(true)
	var readyOnce sync.Once
	a.tviewApp.SetBeforeDrawFunc(func(_ tcell.Screen) bool {
		readyOnce.Do(func() {
			a.uiRunning.Store(true)
			close(a.uiReady)
		})
		return false
	})
	a.tviewApp.SetInputCapture(func(event *tcell.EventKey) *tcell.EventKey {
		switch event.Key() {
		case tcell.KeyCtrlQ:
			a.tviewApp.Stop()
			return nil
		case tcell.KeyF1:
			a.switchPage(pageBrowser)
			return nil
		case tcell.KeyF2:
			a.switchPage(pageLibrary)
			return nil
		case tcell.KeyF3:
			a.switchPage(pageChat)
			return nil
		case tcell.KeyF4:
			a.switchPage(pageNotifications)
			return nil
		case tcell.KeyF5:
			a.switchPage(pageStatus)
			return nil
		case tcell.KeyCtrlL:
			a.logout()
			return nil
		}
		return event
	})
}

func (a *App) buildLoginPage() tview.Primitive {
	a.loginUserInput = tview.NewInputField().SetLabel("Username: ").SetFieldWidth(28)
	a.loginPassInput = tview.NewInputField().SetLabel("Password: ").SetFieldWidth(28).SetMaskCharacter('*')
	a.loginStatus = tview.NewTextView().SetDynamicColors(true).SetText("Enter credentials to sign in or create an account.")

	form := tview.NewForm().
		AddFormItem(a.loginUserInput).
		AddFormItem(a.loginPassInput).
		AddButton("Login", func() { a.doAuth(false) }).
		AddButton("Register", func() { a.doAuth(true) }).
		AddButton("Net Lab [F5]", func() { a.switchPage(pageStatus) }).
		AddButton("Quit", func() { a.tviewApp.Stop() })

	form.SetBorder(true).SetTitle(" MangaHub — Login / Register ")
	form.SetButtonsAlign(tview.AlignCenter)

	box := tview.NewFlex().SetDirection(tview.FlexRow).
		AddItem(nil, 0, 1, false).
		AddItem(tview.NewFlex().
			AddItem(nil, 0, 1, false).
			AddItem(tview.NewFlex().SetDirection(tview.FlexRow).
				AddItem(form, 11, 0, true).
				AddItem(a.loginStatus, 3, 0, false), 60, 0, true).
			AddItem(nil, 0, 1, false), 14, 0, true).
		AddItem(nil, 0, 1, false)
	return box
}

func (a *App) buildBrowserPage() tview.Primitive {
	a.searchInput = tview.NewInputField().
		SetLabel(" Search Manga: ").
		SetFieldWidth(32)
	a.searchInput.SetDoneFunc(func(key tcell.Key) {
		if key == tcell.KeyEnter {
			a.loadMangaSearch(a.searchInput.GetText())
		}
	})
	searchBtn := tview.NewButton("Search").SetSelectedFunc(func() {
		a.loadMangaSearch(a.searchInput.GetText())
	})

	searchRow := tview.NewFlex().SetDirection(tview.FlexColumn).
		AddItem(a.searchInput, 0, 1, true).
		AddItem(searchBtn, 12, 0, false)

	a.mangaTable = tview.NewTable().
		SetBorders(false).
		SetSelectable(true, false)
	a.mangaTable.SetBorder(true).SetTitle(" Catalog Results (Select = Details, 'a' = Add, '/' = Search) ")
	a.mangaTable.SetSelectionChangedFunc(func(row, _ int) {
		a.onMangaRowSelected(row)
	})
	a.mangaTable.SetInputCapture(func(event *tcell.EventKey) *tcell.EventKey {
		switch event.Rune() {
		case 'a', 'A':
			a.addSelectedMangaToLibrary()
			return nil
		case '/':
			a.tviewApp.SetFocus(a.searchInput)
			return nil
		}
		return event
	})

	a.coverImage = tview.NewImage().
		SetColors(tview.TrueColor).
		SetDithering(tview.DitheringNone).
		SetAlign(tview.AlignCenter, tview.AlignCenter)
	a.coverImage.SetBorder(true).SetTitle(" Cover Art (Pixel Preview) ")

	a.detailsView = tview.NewTextView().SetDynamicColors(true).SetWordWrap(true)
	a.detailsView.SetBorder(true).SetTitle(" Manga Details (HTTP -> gRPC / Redis Cache-Aside) ")
	a.detailsView.SetText("Select a manga from the list to inspect details.")

	a.addStatusSelect = tview.NewDropDown().
		SetLabel("Status: ").
		SetOptions([]string{protocol.StatusPlanToRead, protocol.StatusReading, protocol.StatusCompleted}, nil).
		SetCurrentOption(0)
	a.addLibraryBtn = tview.NewButton("Add to Library").SetSelectedFunc(func() {
		a.addSelectedMangaToLibrary()
	})

	addRow := tview.NewFlex().SetDirection(tview.FlexColumn).
		AddItem(a.addStatusSelect, 26, 0, false).
		AddItem(a.addLibraryBtn, 20, 0, false)
	addRow.SetBorder(true).SetTitle(" Add Selected Manga ")

	rightCol := tview.NewFlex().SetDirection(tview.FlexRow).
		AddItem(a.coverImage, 12, 0, false).
		AddItem(a.detailsView, 0, 1, false).
		AddItem(addRow, 3, 0, false)

	split := tview.NewFlex().SetDirection(tview.FlexColumn).
		AddItem(a.mangaTable, 0, 1, false).
		AddItem(rightCol, 0, 1, false)

	return tview.NewFlex().SetDirection(tview.FlexRow).
		AddItem(searchRow, 1, 0, true).
		AddItem(split, 0, 1, false)
}

func (a *App) buildLibraryPage() tview.Primitive {
	a.libraryTable = tview.NewTable().
		SetBorders(false).
		SetSelectable(true, false)
	a.libraryTable.SetBorder(true).SetTitle(" My Library ('+'/'-' = Quick Chapter Step, 'r' = Refresh, Live TCP Sync) ")
	a.libraryTable.SetSelectionChangedFunc(func(row, _ int) {
		a.onLibraryRowSelected(row)
	})
	a.libraryTable.SetInputCapture(func(event *tcell.EventKey) *tcell.EventKey {
		switch event.Rune() {
		case '+', '=':
			a.stepSelectedChapter(1)
			return nil
		case '-':
			a.stepSelectedChapter(-1)
			return nil
		case 'r', 'R':
			a.loadLibrary()
			return nil
		}
		return event
	})

	a.libMangaLabel = tview.NewTextView().SetDynamicColors(true).SetText("Selected: (none)")
	a.libChapterInput = tview.NewInputField().SetLabel("Current Chapter: ").SetFieldWidth(12)
	a.libStatusSelect = tview.NewDropDown().
		SetLabel("Status: ").
		SetOptions([]string{protocol.StatusPlanToRead, protocol.StatusReading, protocol.StatusCompleted}, nil).
		SetCurrentOption(1)
	a.libSaveBtn = tview.NewButton("Save Progress (HTTP + TCP)").SetSelectedFunc(func() {
		a.saveSelectedProgress()
	})

	updateForm := tview.NewForm().
		AddFormItem(a.libChapterInput).
		AddFormItem(a.libStatusSelect).
		AddButton("Save Progress", func() { a.saveSelectedProgress() }).
		AddButton("+1 Ch", func() { a.stepSelectedChapter(1) }).
		AddButton("Refresh", func() { a.loadLibrary() })
	updateForm.SetBorder(true).SetTitle(" Update Chapter Progress ")

	hintView := tview.NewTextView().SetDynamicColors(true).SetWordWrap(true).SetText(
		"[gray]Tip: Highlight any row in the table and press [yellow]+[gray] or [yellow]-[gray] to step chapters instantly across peer TCP sessions.[-]",
	)

	rightPanel := tview.NewFlex().SetDirection(tview.FlexRow).
		AddItem(a.libMangaLabel, 3, 0, false).
		AddItem(updateForm, 10, 0, false).
		AddItem(hintView, 4, 0, false).
		AddItem(nil, 0, 1, false)

	return tview.NewFlex().SetDirection(tview.FlexColumn).
		AddItem(a.libraryTable, 0, 2, true).
		AddItem(rightPanel, 40, 0, false)
}

func (a *App) buildChatPage() tview.Primitive {
	a.roomInput = tview.NewInputField().SetLabel("Room: ").SetText("general").SetFieldWidth(18)
	joinBtn := tview.NewButton("Join Room").SetSelectedFunc(func() {
		a.switchChatRoom(a.roomInput.GetText())
	})
	quickGeneral := tview.NewButton("#general").SetSelectedFunc(func() {
		a.roomInput.SetText("general")
		a.switchChatRoom("general")
	})
	quickOnePiece := tview.NewButton("#one-piece").SetSelectedFunc(func() {
		a.roomInput.SetText("one-piece")
		a.switchChatRoom("one-piece")
	})
	quickSpoilers := tview.NewButton("#spoilers").SetSelectedFunc(func() {
		a.roomInput.SetText("spoilers")
		a.switchChatRoom("spoilers")
	})

	topRow := tview.NewFlex().SetDirection(tview.FlexColumn).
		AddItem(a.roomInput, 26, 0, false).
		AddItem(joinBtn, 13, 0, false).
		AddItem(quickGeneral, 11, 0, false).
		AddItem(quickOnePiece, 13, 0, false).
		AddItem(quickSpoilers, 12, 0, false).
		AddItem(nil, 0, 1, false)

	a.chatView = tview.NewTextView().
		SetDynamicColors(true).
		SetScrollable(true).
		SetWordWrap(true)
	a.chatView.SetBorder(true).SetTitle(" Discussion Room (WebSocket — Auto-Reconnect & Room Isolation) ")

	a.chatInput = tview.NewInputField().SetLabel("Message: ")
	a.chatInput.SetDoneFunc(func(key tcell.Key) {
		if key == tcell.KeyEnter {
			text := strings.TrimSpace(a.chatInput.GetText())
			if text == "" {
				return
			}
			a.chatInput.SetText("")
			go func(msg string) {
				if err := a.wsClient.SendChat(msg); err != nil {
					a.queueDraw(func() {
						a.setFooter("[red]WS send error: " + err.Error())
					})
				}
			}(text)
		}
	})

	return tview.NewFlex().SetDirection(tview.FlexRow).
		AddItem(topRow, 1, 0, false).
		AddItem(a.chatView, 0, 1, false).
		AddItem(a.chatInput, 1, 0, true)
}

func (a *App) buildNotificationsPage() tview.Primitive {
	a.notifStatusView = tview.NewTextView().SetDynamicColors(true)
	a.notifToggleBtn = tview.NewButton("Subscribe UDP Alerts").SetSelectedFunc(func() {
		a.toggleUDPSubscription()
	})
	top := tview.NewFlex().SetDirection(tview.FlexColumn).
		AddItem(a.notifStatusView, 0, 1, false).
		AddItem(a.notifToggleBtn, 26, 0, true)
	top.SetBorder(true).SetTitle(" UDP Chapter Release Subscription ")

	a.notifListView = tview.NewTextView().SetDynamicColors(true).SetScrollable(true).SetWordWrap(true)
	a.notifListView.SetBorder(true).SetTitle(" Incoming UDP Datagrams (Best-Effort) ")
	a.notifListView.SetText("No UDP chapter alerts received yet. Subscribe above, then trigger a chapter release in [F5] or via PowerShell.")

	return tview.NewFlex().SetDirection(tview.FlexRow).
		AddItem(top, 4, 0, true).
		AddItem(a.notifListView, 0, 1, false)
}

func (a *App) buildStatusPage() tview.Primitive {
	a.statusInfoView = tview.NewTextView().SetDynamicColors(true).SetWordWrap(true)
	a.statusInfoView.SetBorder(true).SetTitle(" Network Telemetry & Shortcuts ")

	a.adminMangaInput = tview.NewInputField().SetLabel("Manga ID: ").SetText("one-piece").SetFieldWidth(22)
	a.adminChapInput = tview.NewInputField().SetLabel("Chapters (0=+1): ").SetText("0").SetFieldWidth(10)
	a.adminKeyInput = tview.NewInputField().SetLabel("Admin Key: ").SetText(a.cfg.AdminAPIKey).SetFieldWidth(22).SetMaskCharacter('*')

	adminForm := tview.NewForm().
		AddFormItem(a.adminMangaInput).
		AddFormItem(a.adminChapInput).
		AddFormItem(a.adminKeyInput).
		AddButton("Release Chapter (gRPC+UDP)", func() { a.triggerAdminRelease() }).
		AddButton("Probe /api/health", func() { a.checkBackendHealth() })
	adminForm.SetBorder(true).SetTitle(" Demo Lab — Admin Chapter Release Trigger (F04/F06/F07) ")

	a.wireLogView = tview.NewTextView().SetDynamicColors(true).SetScrollable(true).SetWordWrap(true)
	a.wireLogView.SetBorder(true).SetTitle(" Live Wire Packet Inspector (HTTP / TCP NDJSON / UDP / WebSocket) ")
	a.wireLogView.SetText("[gray]Live protocol frames will appear here as you interact...[-]")

	rightCol := tview.NewFlex().SetDirection(tview.FlexRow).
		AddItem(adminForm, 11, 0, true).
		AddItem(a.wireLogView, 0, 1, false)

	return tview.NewFlex().SetDirection(tview.FlexColumn).
		AddItem(a.statusInfoView, 0, 1, false).
		AddItem(rightCol, 0, 1, true)
}

func (a *App) switchPage(name string) {
	a.stateMu.Lock()
	loggedIn := a.loggedIn
	a.stateMu.Unlock()
	if !loggedIn && name != pageLogin && name != pageStatus {
		a.setFooter("[yellow]Please log in first before opening " + name)
		return
	}

	a.stateMu.Lock()
	a.activePage = name
	if name == pageNotifications {
		a.unreadNotifs = 0
	}
	healthLine := a.lastHealthMsg
	a.stateMu.Unlock()

	a.pages.SwitchToPage(name)
	a.refreshHeader()

	switch name {
	case pageBrowser:
		a.tviewApp.SetFocus(a.searchInput)
		a.stateMu.Lock()
		empty := len(a.mangaList) == 0
		a.stateMu.Unlock()
		if empty {
			a.loadMangaSearch("")
		}
	case pageLibrary:
		a.tviewApp.SetFocus(a.libraryTable)
		a.loadLibrary()
	case pageChat:
		a.tviewApp.SetFocus(a.chatInput)
	case pageNotifications:
		a.refreshNotificationsView()
		a.tviewApp.SetFocus(a.notifToggleBtn)
	case pageStatus:
		a.refreshStatusView(healthLine)
		a.checkBackendHealth()
	}
}

func (a *App) doAuth(isRegister bool) {
	username := strings.TrimSpace(a.loginUserInput.GetText())
	password := a.loginPassInput.GetText()
	if username == "" || password == "" {
		a.loginStatus.SetText("[red]Username and password are required.")
		return
	}
	a.loginStatus.SetText("[yellow]Contacting backend over HTTP...")

	go func() {
		ctx, cancel := context.WithTimeout(a.ctx, 5*time.Second)
		defer cancel()

		var (
			resp protocol.AuthResponse
			err  error
		)
		if isRegister {
			resp, err = a.httpClient.Register(ctx, username, password)
		} else {
			resp, err = a.httpClient.Login(ctx, username, password)
		}
		if err != nil {
			a.queueDraw(func() {
				a.loginStatus.SetText("[red]" + tview.Escape(err.Error()))
				a.setFooter("[red]Auth failed: " + err.Error())
			})
			return
		}

		// Start auto-reconnecting TCP progress sync and WebSocket discussion loops.
		a.tcpClient.Start(a.ctx, resp.Token, a.httpClient.SessionID())
		a.wsClient.StartAuto(a.ctx, resp.Token, "general")

		a.stateMu.Lock()
		a.loggedIn = true
		a.stateMu.Unlock()

		a.queueDraw(func() {
			a.loginPassInput.SetText("")
			a.loginStatus.SetText("[green]Signed in as " + tview.Escape(resp.User.Username))
			a.setFooter("[green]Logged in as " + resp.User.Username + " (Session " + a.httpClient.SessionID() + ")")
			a.switchPage(pageBrowser)
		})
	}()
}

func (a *App) logout() {
	go func() {
		a.tcpClient.Stop()
		_ = a.udpClient.Unsubscribe()
		a.wsClient.Stop()
		a.httpClient.ClearAuth()

		a.stateMu.Lock()
		a.loggedIn = false
		a.libraryItems = nil
		a.chatHistory = nil
		a.stateMu.Unlock()

		a.queueDraw(func() {
			a.switchPage(pageLogin)
			a.setFooter("Logged out.")
		})
	}()
}

func (a *App) loadMangaSearch(query string) {
	a.setFooter("[yellow]Searching catalog via HTTP -> gRPC...")
	go func() {
		ctx, cancel := context.WithTimeout(a.ctx, 5*time.Second)
		defer cancel()
		items, err := a.httpClient.SearchManga(ctx, query)
		if err != nil {
			a.queueDraw(func() {
				a.setFooter("[red]Search error: " + err.Error())
			})
			return
		}

		a.stateMu.Lock()
		a.mangaList = items
		for _, m := range items {
			a.knownTotals[m.ID] = m.TotalChapters
		}
		a.stateMu.Unlock()

		a.queueDraw(func() {
			a.renderMangaTable(items)
			a.setFooter(fmt.Sprintf("[green]Loaded %d manga from CatalogService (gRPC).", len(items)))
		})
	}()
}

func (a *App) renderMangaTable(items []protocol.MangaDTO) {
	a.mangaTable.Clear()
	headers := []string{"Title", "Author", "Status", "Ch"}
	for col, h := range headers {
		a.mangaTable.SetCell(0, col, tview.NewTableCell(h).
			SetTextColor(tcell.ColorYellow).
			SetSelectable(false).
			SetAttributes(tcell.AttrBold))
	}
	for i, m := range items {
		row := i + 1
		a.mangaTable.SetCell(row, 0, tview.NewTableCell(m.Title).SetMaxWidth(26))
		a.mangaTable.SetCell(row, 1, tview.NewTableCell(m.Author).SetMaxWidth(18))
		a.mangaTable.SetCell(row, 2, tview.NewTableCell(m.Status))
		a.mangaTable.SetCell(row, 3, tview.NewTableCell(fmt.Sprintf("%d", m.TotalChapters)))
	}
	if len(items) > 0 {
		a.mangaTable.Select(1, 0)
		a.onMangaRowSelected(1)
	} else {
		a.coverImage.SetImage(nil)
		a.detailsView.SetText("No manga matched your search.")
	}
}

func (a *App) onMangaRowSelected(row int) {
	idx := row - 1
	a.stateMu.Lock()
	if idx < 0 || idx >= len(a.mangaList) {
		a.stateMu.Unlock()
		return
	}
	id := a.mangaList[idx].ID
	a.stateMu.Unlock()

	go func(mangaID string) {
		ctx, cancel := context.WithTimeout(a.ctx, 5*time.Second)
		defer cancel()
		m, xCache, err := a.httpClient.GetManga(ctx, mangaID)
		if err != nil {
			a.queueDraw(func() {
				a.detailsView.SetText("[red]Error fetching details: " + tview.Escape(err.Error()))
				a.setFooter("[red]GetManga failed: " + err.Error())
			})
			return
		}
		a.stateMu.Lock()
		a.selectedManga = &m
		a.knownTotals[m.ID] = m.TotalChapters
		a.stateMu.Unlock()

		cover := loadOrGenerateCover(m)
		a.queueDraw(func() {
			a.coverImage.SetImage(cover)
			cacheBadge := xCache
			if cacheBadge == "" {
				cacheBadge = "NONE"
			}
			a.detailsView.SetText(fmt.Sprintf(
				"[yellow::b]%s[-:-:-]\n[gray]ID:[-] %s  |  [gray]X-Cache:[-] [aqua]%s[-]\n\n[white]Author:[-] %s\n[white]Genres:[-] %s\n[white]Status:[-] %s\n[white]Total Chapters:[-] %d\n\n[white]Description:[-]\n%s",
				tview.Escape(m.Title),
				tview.Escape(m.ID),
				tview.Escape(cacheBadge),
				tview.Escape(m.Author),
				tview.Escape(strings.Join(m.Genres, ", ")),
				tview.Escape(m.Status),
				m.TotalChapters,
				tview.Escape(m.Description),
			))
		})
	}(id)
}

func (a *App) addSelectedMangaToLibrary() {
	a.stateMu.Lock()
	sel := a.selectedManga
	a.stateMu.Unlock()
	if sel == nil {
		a.setFooter("[yellow]Select a manga first.")
		return
	}
	_, statusVal := a.addStatusSelect.GetCurrentOption()
	if statusVal == "" {
		statusVal = protocol.StatusPlanToRead
	}

	go func(mangaID, st string) {
		ctx, cancel := context.WithTimeout(a.ctx, 5*time.Second)
		defer cancel()
		item, err := a.httpClient.AddLibrary(ctx, mangaID, st)
		if err != nil {
			a.queueDraw(func() {
				a.setFooter("[red]Add to library failed: " + err.Error())
			})
			return
		}
		a.queueDraw(func() {
			a.setFooter(fmt.Sprintf("[green]Added %s (%s) to library.", item.MangaID, item.Status))
		})
	}(sel.ID, statusVal)
}

func (a *App) loadLibrary() {
	go func() {
		ctx, cancel := context.WithTimeout(a.ctx, 5*time.Second)
		defer cancel()
		items, err := a.httpClient.ListLibrary(ctx)
		if err != nil {
			a.queueDraw(func() {
				a.setFooter("[red]Load library failed: " + err.Error())
			})
			return
		}
		a.stateMu.Lock()
		a.libraryItems = items
		a.stateMu.Unlock()

		a.queueDraw(func() {
			a.renderLibraryTable(items)
		})
	}()
}

func (a *App) renderLibraryTable(items []protocol.LibraryItemDTO) {
	prevRow, _ := a.libraryTable.GetSelection()
	a.libraryTable.Clear()
	headers := []string{"Manga ID", "Status", "Progress", "Ver", "Updated"}
	for col, h := range headers {
		a.libraryTable.SetCell(0, col, tview.NewTableCell(h).
			SetTextColor(tcell.ColorYellow).
			SetSelectable(false).
			SetAttributes(tcell.AttrBold))
	}

	a.stateMu.Lock()
	totals := make(map[string]int32, len(a.knownTotals))
	for k, v := range a.knownTotals {
		totals[k] = v
	}
	a.stateMu.Unlock()

	for i, item := range items {
		row := i + 1
		progText := formatProgressCell(item.CurrentChapter, totals[item.MangaID])
		a.libraryTable.SetCell(row, 0, tview.NewTableCell(item.MangaID))
		a.libraryTable.SetCell(row, 1, tview.NewTableCell(item.Status))
		a.libraryTable.SetCell(row, 2, tview.NewTableCell(progText))
		a.libraryTable.SetCell(row, 3, tview.NewTableCell(fmt.Sprintf("v%d", item.Version)))
		a.libraryTable.SetCell(row, 4, tview.NewTableCell(shortTime(item.UpdatedAt)))
	}
	if len(items) > 0 {
		targetRow := 1
		if prevRow >= 1 && prevRow <= len(items) {
			targetRow = prevRow
		}
		a.libraryTable.Select(targetRow, 0)
		a.onLibraryRowSelected(targetRow)
	}
}

func formatProgressCell(cur, total int32) string {
	if total <= 0 {
		return fmt.Sprintf("ch %d", cur)
	}
	const width = 8
	filled := int(cur) * width / int(total)
	if filled < 0 {
		filled = 0
	}
	if filled > width {
		filled = width
	}
	pct := int(cur) * 100 / int(total)
	bar := strings.Repeat("#", filled) + strings.Repeat("-", width-filled)
	return fmt.Sprintf("%d/%d [%s] %d%%", cur, total, bar, pct)
}

func (a *App) onLibraryRowSelected(row int) {
	idx := row - 1
	a.stateMu.Lock()
	if idx < 0 || idx >= len(a.libraryItems) {
		a.stateMu.Unlock()
		return
	}
	item := a.libraryItems[idx]
	a.selectedLibID = item.MangaID
	a.stateMu.Unlock()

	a.libMangaLabel.SetText(fmt.Sprintf("Selected: [yellow]%s[-]\nVersion: v%d", tview.Escape(item.MangaID), item.Version))
	a.libChapterInput.SetText(fmt.Sprintf("%d", item.CurrentChapter))
	switch item.Status {
	case protocol.StatusPlanToRead:
		a.libStatusSelect.SetCurrentOption(0)
	case protocol.StatusReading:
		a.libStatusSelect.SetCurrentOption(1)
	case protocol.StatusCompleted:
		a.libStatusSelect.SetCurrentOption(2)
	}
}

func (a *App) stepSelectedChapter(delta int32) {
	a.stateMu.Lock()
	mangaID := a.selectedLibID
	var cur protocol.LibraryItemDTO
	found := false
	for _, it := range a.libraryItems {
		if it.MangaID == mangaID {
			cur = it
			found = true
			break
		}
	}
	a.stateMu.Unlock()
	if !found {
		a.setFooter("[yellow]Select a library item first.")
		return
	}
	next := cur.CurrentChapter + delta
	if next < 0 {
		next = 0
	}
	nextStatus := cur.Status
	if next > 0 && nextStatus == protocol.StatusPlanToRead {
		nextStatus = protocol.StatusReading
	}
	a.submitProgressUpdate(mangaID, next, nextStatus)
}

func (a *App) saveSelectedProgress() {
	a.stateMu.Lock()
	mangaID := a.selectedLibID
	a.stateMu.Unlock()
	if mangaID == "" {
		a.setFooter("[yellow]Select a library item first.")
		return
	}
	chStr := strings.TrimSpace(a.libChapterInput.GetText())
	ch, err := strconv.Atoi(chStr)
	if err != nil {
		a.setFooter("[red]Chapter must be an integer.")
		return
	}
	_, statusVal := a.libStatusSelect.GetCurrentOption()
	a.submitProgressUpdate(mangaID, int32(ch), statusVal)
}

func (a *App) submitProgressUpdate(mangaID string, chapter int32, statusVal string) {
	go func() {
		ctx, cancel := context.WithTimeout(a.ctx, 5*time.Second)
		defer cancel()
		updated, err := a.httpClient.UpdateProgress(ctx, mangaID, chapter, statusVal)
		if err != nil {
			a.queueDraw(func() {
				a.setFooter("[red]Update failed: " + err.Error())
			})
			return
		}
		a.applyProgressLocally(updated)
		a.queueDraw(func() {
			a.stateMu.Lock()
			items := append([]protocol.LibraryItemDTO(nil), a.libraryItems...)
			a.stateMu.Unlock()
			a.renderLibraryTable(items)
			a.setFooter(fmt.Sprintf("[green]Saved %s -> ch %d (v%d); TCP pushed to peer sessions.", updated.MangaID, updated.CurrentChapter, updated.Version))
		})
	}()
}

// applyProgressLocally enforces monotonic server-side version ordering.
func (a *App) applyProgressLocally(updated protocol.LibraryItemDTO) bool {
	a.stateMu.Lock()
	defer a.stateMu.Unlock()
	for i := range a.libraryItems {
		if a.libraryItems[i].MangaID == updated.MangaID {
			if updated.Version > 0 && a.libraryItems[i].Version > updated.Version {
				return false
			}
			a.libraryItems[i] = updated
			return true
		}
	}
	a.libraryItems = append([]protocol.LibraryItemDTO{updated}, a.libraryItems...)
	return true
}

func (a *App) handleTCPProgress(evt protocol.TCPMessage) {
	raw, _ := json.Marshal(evt)
	applied := a.applyProgressLocally(protocol.LibraryItemDTO{
		UserID:         evt.UserID,
		MangaID:        evt.MangaID,
		Status:         evt.Status,
		CurrentChapter: evt.Chapter,
		UpdatedAt:      evt.UpdatedAt,
		Version:        evt.Version,
	})
	if !applied {
		a.appendWireEvent(fmt.Sprintf("[red][TCP << STALE IGNORED] %s[-]", tview.Escape(string(raw))))
		return
	}
	a.appendWireEvent(fmt.Sprintf("[aqua][TCP <<] %s[-]", tview.Escape(string(raw))))

	a.queueDraw(func() {
		a.stateMu.Lock()
		items := append([]protocol.LibraryItemDTO(nil), a.libraryItems...)
		selected := a.selectedLibID
		a.stateMu.Unlock()
		a.renderLibraryTable(items)
		if selected == evt.MangaID {
			a.libChapterInput.SetText(fmt.Sprintf("%d", evt.Chapter))
		}
		a.setFooter(fmt.Sprintf("[aqua]TCP SYNC: %s updated to chapter %d (v%d) from another session!", evt.MangaID, evt.Chapter, evt.Version))
	})
}

func (a *App) handleTCPStatus(connected bool, detail string) {
	a.stateMu.Lock()
	a.tcpConnected = connected
	a.tcpDetail = detail
	a.stateMu.Unlock()
	a.appendWireEvent(fmt.Sprintf("[aqua][TCP] connected=%v (%s)[-]", connected, tview.Escape(detail)))
	a.queueDraw(func() {
		a.refreshHeader()
	})
}

func (a *App) toggleUDPSubscription() {
	if a.udpClient.IsSubscribed() {
		go func() {
			_ = a.udpClient.Unsubscribe()
			a.queueDraw(func() {
				a.setFooter("Sent UDP unsubscribe datagram.")
			})
		}()
		return
	}
	tok := a.httpClient.Token()
	if tok == "" {
		a.setFooter("[red]Log in first before subscribing over UDP.")
		return
	}
	go func() {
		if err := a.udpClient.Subscribe(tok); err != nil {
			a.queueDraw(func() {
				a.setFooter("[red]UDP subscribe failed: " + err.Error())
			})
			return
		}
		a.queueDraw(func() {
			a.setFooter("Sent UDP subscribe datagram.")
		})
	}()
}

func (a *App) handleUDPChapter(evt protocol.UDPMessage) {
	raw, _ := json.Marshal(evt)
	a.appendWireEvent(fmt.Sprintf("[magenta][UDP <<] %s[-]", tview.Escape(string(raw))))

	a.stateMu.Lock()
	a.notifications = append([]protocol.UDPMessage{evt}, a.notifications...)
	a.knownTotals[evt.MangaID] = evt.Chapter
	if a.activePage != pageNotifications {
		a.unreadNotifs++
	}
	a.stateMu.Unlock()

	a.queueDraw(func() {
		a.refreshHeader()
		a.refreshNotificationsView()
		a.setFooter(fmt.Sprintf("[magenta]UDP ALERT: %s Chapter %d released!", evt.Title, evt.Chapter))
	})
}

func (a *App) handleUDPStatus(subscribed bool, localAddr, detail string) {
	a.stateMu.Lock()
	a.udpSubscribed = subscribed
	a.udpLocalAddr = localAddr
	a.udpDetail = detail
	a.stateMu.Unlock()
	a.appendWireEvent(fmt.Sprintf("[magenta][UDP] subscribed=%v local=%s (%s)[-]", subscribed, tview.Escape(localAddr), tview.Escape(detail)))

	a.queueDraw(func() {
		a.refreshHeader()
		a.refreshNotificationsView()
	})
}

func (a *App) refreshNotificationsView() {
	a.stateMu.Lock()
	sub := a.udpSubscribed
	local := a.udpLocalAddr
	detail := a.udpDetail
	list := append([]protocol.UDPMessage(nil), a.notifications...)
	a.stateMu.Unlock()

	stateLabel := "[red]UNSUBSCRIBED[-]"
	btnLabel := "Subscribe UDP Alerts"
	if sub {
		stateLabel = "[green]SUBSCRIBED[-]"
		btnLabel = "Unsubscribe UDP Alerts"
	}
	a.notifToggleBtn.SetLabel(btnLabel)
	a.notifStatusView.SetText(fmt.Sprintf("State: %s | Local UDP Socket: %s\nDetail: %s", stateLabel, tview.Escape(local), tview.Escape(detail)))

	if len(list) == 0 {
		return
	}
	var sb strings.Builder
	for _, n := range list {
		fmt.Fprintf(&sb, "[magenta][%s][-] [yellow]%s[-] (%s) -> Chapter [green]%d[-]\n",
			tview.Escape(n.ReleasedAt), tview.Escape(n.Title), tview.Escape(n.MangaID), n.Chapter)
	}
	a.notifListView.SetText(sb.String())
}

func (a *App) switchChatRoom(room string) {
	clean := strings.TrimSpace(room)
	if clean == "" {
		return
	}
	go func() {
		if !a.wsClient.IsConnected() {
			a.wsClient.StartAuto(a.ctx, a.httpClient.Token(), clean)
			return
		}
		if err := a.wsClient.SwitchRoom(clean); err != nil {
			a.queueDraw(func() {
				a.setFooter("[red]WS join room failed: " + err.Error())
			})
		}
	}()
}

func (a *App) handleWSMessage(msg protocol.WSMessage) {
	raw, _ := json.Marshal(msg)
	a.appendWireEvent(fmt.Sprintf("[green][WS  <<] %s[-]", tview.Escape(string(raw))))

	var line string
	switch msg.Type {
	case protocol.WSTypeChat:
		line = fmt.Sprintf("[gray][%s][-] [aqua]#%s[-] [yellow]%s[-]: %s",
			tview.Escape(shortTime(msg.Timestamp)), tview.Escape(msg.Room), tview.Escape(msg.Sender), tview.Escape(msg.Text))
	case protocol.WSTypeSystem:
		line = fmt.Sprintf("[green]* %s[-]", tview.Escape(msg.Text))
	case protocol.WSTypeError:
		line = fmt.Sprintf("[red]! %s[-]", tview.Escape(msg.Message))
	default:
		return
	}

	a.stateMu.Lock()
	a.chatHistory = append(a.chatHistory, line)
	if len(a.chatHistory) > 200 {
		a.chatHistory = a.chatHistory[len(a.chatHistory)-200:]
	}
	joined := strings.Join(a.chatHistory, "\n")
	a.stateMu.Unlock()

	a.queueDraw(func() {
		a.chatView.SetText(joined)
		a.chatView.ScrollToEnd()
	})
}

func (a *App) handleWSStatus(connected bool, room, detail string) {
	a.stateMu.Lock()
	a.wsConnected = connected
	a.wsRoom = room
	a.wsDetail = detail
	a.stateMu.Unlock()
	a.appendWireEvent(fmt.Sprintf("[green][WS ] connected=%v room=#%s (%s)[-]", connected, tview.Escape(room), tview.Escape(detail)))

	a.queueDraw(func() {
		a.refreshHeader()
	})
}

func (a *App) triggerAdminRelease() {
	mangaID := strings.TrimSpace(a.adminMangaInput.GetText())
	chapStr := strings.TrimSpace(a.adminChapInput.GetText())
	adminKey := strings.TrimSpace(a.adminKeyInput.GetText())
	if mangaID == "" {
		a.setFooter("[red]Manga ID is required for chapter release.")
		return
	}
	ch := 0
	if chapStr != "" {
		var err error
		ch, err = strconv.Atoi(chapStr)
		if err != nil || ch < 0 {
			a.setFooter("[red]Chapters must be >= 0 (0 = auto +1).")
			return
		}
	}

	go func() {
		ctx, cancel := context.WithTimeout(a.ctx, 5*time.Second)
		defer cancel()
		rel, err := a.httpClient.ReleaseChapter(ctx, mangaID, int32(ch), adminKey)
		if err != nil {
			a.queueDraw(func() {
				a.setFooter("[red]Admin release failed: " + err.Error())
			})
			return
		}
		a.stateMu.Lock()
		a.knownTotals[rel.Manga.ID] = rel.Manga.TotalChapters
		a.stateMu.Unlock()

		a.queueDraw(func() {
			a.setFooter(fmt.Sprintf(
				"[green]Released %s ch %d->%d (UDP sent=%d, Redis DEL=%v)",
				rel.Manga.ID, rel.PreviousChapters, rel.Manga.TotalChapters, rel.UDPSent, rel.CacheInvalidated,
			))
		})
		a.checkBackendHealth()
	}()
}

func (a *App) checkBackendHealth() {
	go func() {
		ctx, cancel := context.WithTimeout(a.ctx, 3*time.Second)
		defer cancel()
		h, err := a.httpClient.Health(ctx)
		msg := ""
		if err != nil {
			msg = "[red]Health check failed: " + tview.Escape(err.Error())
		} else {
			msg = fmt.Sprintf(
				"[green]Backend=%s[-] | [aqua]Catalog(gRPC)=%s[-] (RTT=%.2fms) | [yellow]Redis=%s[-]\n"+
					"TCP Hub:   active_sessions=%d | events_pushed=%d | slow_drops=%d\n"+
					"UDP Alert: subscribers=%d | datagrams_sent=%d | send_errors=%d\n"+
					"WS Hub:    active_rooms=%d | active_clients=%d | broadcasts=%d\n"+
					"Redis F07: hits=%d | misses=%d | bypass=%d | invalidations=%d",
				h.Status, h.Catalog, h.CatalogRTTMs, h.Redis,
				h.TCPActiveSessions, h.TCPEventsPushed, h.TCPSlowDrops,
				h.UDPSubscribers, h.UDPDatagramsSent, h.UDPSendErrors,
				h.WSActiveRooms, h.WSActiveClients, h.WSBroadcasts,
				h.CacheHits, h.CacheMisses, h.CacheBypasses, h.CacheInvalidations,
			)
		}
		a.stateMu.Lock()
		a.lastHealthMsg = msg
		a.stateMu.Unlock()

		a.queueDraw(func() {
			a.refreshStatusView(msg)
		})
	}()
}

func (a *App) appendWireEvent(formatted string) {
	stamp := time.Now().Format("15:04:05.000")
	entry := fmt.Sprintf("[gray]%s[-] %s", stamp, formatted)

	a.stateMu.Lock()
	a.wireEvents = append(a.wireEvents, entry)
	if len(a.wireEvents) > 80 {
		a.wireEvents = a.wireEvents[len(a.wireEvents)-80:]
	}
	joined := strings.Join(a.wireEvents, "\n")
	ready := a.wireLogView != nil
	a.stateMu.Unlock()

	if ready && a.uiRunning.Load() {
		go a.queueDraw(func() {
			a.wireLogView.SetText(joined)
			a.wireLogView.ScrollToEnd()
		})
	}
}

func (a *App) refreshStatusView(healthLine string) {
	a.stateMu.Lock()
	tcpOn := a.tcpConnected
	tcpDet := a.tcpDetail
	udpSub := a.udpSubscribed
	udpAddr := a.udpLocalAddr
	wsOn := a.wsConnected
	wsRoom := a.wsRoom
	a.stateMu.Unlock()

	user := a.httpClient.User()
	a.statusInfoView.SetText(fmt.Sprintf(
		"[yellow::b]Client Session & Socket Endpoints[-:-:-]\n"+
			"User: %s (ID=%d) | Session: %s\n"+
			"HTTP: %s\n"+
			"TCP:  %s (connected=%v, %s)\n"+
			"UDP:  %s (local=%s, subscribed=%v)\n"+
			"WS:   %s (connected=%v, room=#%s)\n\n"+
			"[yellow::b]Backend Live Protocol Telemetry (/api/health)[-:-:-]\n%s\n\n"+
			"[yellow::b]Keyboard Shortcuts[-:-:-]\n"+
			"F1: Manga Browser   F2: My Library (+ / - / r)\n"+
			"F3: Discussion (WS) F4: UDP Alerts   F5: Net Lab & Wire Log\n"+
			"Ctrl+L: Logout      Ctrl+Q: Quit     Tab: Cycle Focus\n"+
			"Browser Table: Arrows = Details, 'a' = Add, '/' = Search",
		tview.Escape(user.Username), user.ID, tview.Escape(a.httpClient.SessionID()),
		tview.Escape(a.cfg.BackendHTTPURL),
		tview.Escape(a.cfg.BackendTCPAddr), tcpOn, tview.Escape(tcpDet),
		tview.Escape(a.cfg.BackendUDPAddr), tview.Escape(udpAddr), udpSub,
		tview.Escape(a.cfg.BackendWSURL), wsOn, tview.Escape(wsRoom),
		healthLine,
	))
}

func (a *App) refreshHeader() {
	a.stateMu.Lock()
	loggedIn := a.loggedIn
	tcpOn := a.tcpConnected
	udpSub := a.udpSubscribed
	wsOn := a.wsConnected
	wsRoom := a.wsRoom
	unread := a.unreadNotifs
	active := a.activePage
	a.stateMu.Unlock()

	userLabel := "guest"
	if loggedIn {
		userLabel = a.httpClient.User().Username
	}
	tcpBadge := "[red]TCP:OFF[-]"
	if tcpOn {
		tcpBadge = "[green]TCP:ON[-]"
	}
	udpBadge := "[yellow]UDP:OFF[-]"
	if udpSub {
		udpBadge = "[green]UDP:SUB[-]"
	}
	wsBadge := "[red]WS:OFF[-]"
	if wsOn {
		wsBadge = fmt.Sprintf("[green]WS:#%s[-]", tview.Escape(wsRoom))
	}
	notifTab := "[F4] Notif"
	if unread > 0 {
		notifTab = fmt.Sprintf("[magenta][F4] Notif(%d)[-]", unread)
	}

	line1 := fmt.Sprintf(" [yellow::b]MangaHub[-] | User: [aqua]%s[-] | %s | %s | %s", tview.Escape(userLabel), tcpBadge, udpBadge, wsBadge)
	line2 := fmt.Sprintf(" [white]Active: %s[-]  |  [F1] Browser  [F2] Library  [F3] Chat  %s  [F5] NetLab  [Ctrl+L] Logout  [Ctrl+Q] Quit",
		tview.Escape(active), notifTab)
	a.headerBar.SetText(line1 + "\n" + line2)
}

func (a *App) setFooter(msg string) {
	a.footerBar.SetText(" " + msg)
}

func shortTime(rfc3339 string) string {
	t, err := time.Parse(time.RFC3339, rfc3339)
	if err != nil {
		return rfc3339
	}
	return t.Local().Format("15:04:05")
}
