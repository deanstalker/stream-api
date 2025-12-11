package app

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"github.com/deanstalker/dean-stalker-stream-overlay/pkg/model"
	"io"
	"log"
	"math/rand"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

type App struct {
	mu            sync.Mutex
	queue         []model.Donation
	current       *model.Donation
	isProcessing  bool
	companionConf map[string]any

	// RSS state
	rss struct {
		url            string
		isPolling      bool
		cancel         context.CancelFunc
		processedItems map[string]struct{}
		lastPubDate    string
		config         map[string]any
	}
}

func NewApp() *App {
	a := &App{
		queue:         make([]model.Donation, 0, 64),
		companionConf: map[string]any{"enabled": true, "row": 0, "column": 0},
	}
	a.rss.processedItems = map[string]struct{}{}
	a.rss.config = map[string]any{
		"feedUrl":     "",
		"interval":    30000,
		"lastPubDate": "",
	}
	return a
}

func withCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-Requested-With")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (a *App) queueCount() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.queue)
}

func (a *App) statusPayload() map[string]any {
	a.mu.Lock()
	defer a.mu.Unlock()
	var cur any = nil
	if a.current != nil {
		c := *a.current
		cur = c
	}
	// JS uses { count, current, queue, isProcessing } in some endpoints
	return map[string]any{
		"count":        len(a.queue),
		"current":      cur,
		"queue":        a.queue,
		"isProcessing": a.isProcessing,
	}
}

func randomDonation() model.Donation {
	names := []string{"Alex", "Sam", "Jordan", "Riley", "Taylor", "Chris", "Pat", "Morgan"}
	msgs := []string{
		"Love your work!", "Keep it up!", "Big fan of the stream!", "Thanks for the content!",
		"Cheers!", "Much appreciated!", "Legend!", "This made my day!",
	}
	return model.Donation{
		Title:     fmt.Sprintf("donation-%d-%03d", time.Now().UnixMilli(), rand.Intn(1000)),
		Author:    names[rand.Intn(len(names))],
		Amount:    float64([]int{3, 5, 8, 10, 12, 15}[rand.Intn(6)]),
		Message:   msgs[rand.Intn(len(msgs))],
		Source:    "random",
		CreatedAt: time.Now().UTC(),
	}
}

// ---- RSS minimal parser ----

type rssFeed struct {
	Channel rssChannel `xml:"channel"`
}
type rssChannel struct {
	Items []rssItem `xml:"item"`
}
type rssItem struct {
	Title       string `xml:"title"`
	Description string `xml:"description"`
	Link        string `xml:"link"`
	GUID        string `xml:"guid"`
	PubDate     string `xml:"pubDate"`
}

func (a *App) fetchRSSOnce(ctx context.Context) (int, error) {
	a.mu.Lock()
	url := a.rss.url
	a.mu.Unlock()

	if strings.TrimSpace(url) == "" {
		return 0, errors.New("rss url not configured")
	}

	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		b, _ := io.ReadAll(resp.Body)
		return 0, fmt.Errorf("status %d: %s", resp.StatusCode, string(b))
	}
	var feed rssFeed
	if err := xml.NewDecoder(resp.Body).Decode(&feed); err != nil {
		return 0, err
	}

	added := 0
	for _, it := range feed.Channel.Items {
		guid := it.GUID
		if guid == "" {
			guid = it.Link + "|" + it.Title
		}
		a.mu.Lock()
		if _, ok := a.rss.processedItems[guid]; ok {
			a.mu.Unlock()
			continue
		}
		a.rss.processedItems[guid] = struct{}{}
		a.rss.lastPubDate = it.PubDate
		a.mu.Unlock()

		d := model.Donation{
			Title:     it.Title,
			Author:    "RSS",
			Message:   strings.TrimSpace(it.Title + " — " + it.Description),
			Source:    "rss",
			CreatedAt: time.Now().UTC(),
		}
		a.mu.Lock()
		a.queue = append(a.queue, d)
		a.mu.Unlock()
		added++
	}
	return added, nil
}

func (a *App) rssLoop(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if _, err := a.fetchRSSOnce(ctx); err != nil {
				log.Printf("rss error: %v", err)
			}
		}
	}
}

// ---- Handlers implementing JS JSON shapes ----

func (a *App) getQueueCount(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, 200, map[string]any{"count": a.queueCount()})
}

func (a *App) getQueueStatus(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, 200, a.statusPayload())
}

func (a *App) postShowNext(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	defer a.mu.Unlock()

	if len(a.queue) == 0 {
		writeJSON(w, 200, map[string]any{"error": "No items in queue"})
		return
	}

	wasReplaced := a.current != nil
	next := a.queue[0]
	a.queue = a.queue[1:]
	a.current = &next

	msg := "Now showing next donation"
	if wasReplaced {
		msg = "Replaced current donation"
	}

	writeJSON(w, 200, map[string]any{
		"message":      msg,
		"current":      a.current,
		"queue_count":  len(a.queue),
		"was_replaced": wasReplaced,
	})
}

func (a *App) postHideCurrent(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	a.current = nil
	qc := len(a.queue)
	a.mu.Unlock()

	writeJSON(w, 200, map[string]any{
		"message":     "Current donation hidden",
		"queue_count": qc,
	})
}

func (a *App) postShowNextTimed(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path
	seconds := 8
	if parts := strings.Split(strings.Trim(path, "/"), "/"); len(parts) > 0 {
		if v, err := strconv.Atoi(parts[len(parts)-1]); err == nil {
			seconds = v
		}
	}
	// show next
	a.mu.Lock()
	if len(a.queue) == 0 {
		a.mu.Unlock()
		writeJSON(w, 200, map[string]any{"error": "No items in queue"})
		return
	}
	d := a.queue[0]
	a.queue = a.queue[1:]
	a.current = &d
	qc := len(a.queue)
	a.mu.Unlock()

	// auto hide
	go func() {
		time.Sleep(time.Duration(seconds) * time.Second)
		a.mu.Lock()
		a.current = nil
		a.mu.Unlock()
	}()

	writeJSON(w, 200, map[string]any{
		"message":     fmt.Sprintf("Showing donation for %d seconds", seconds),
		"donation":    d,
		"queue_count": qc,
		"duration":    seconds,
	})
}

func (a *App) postAddRandomDonation(w http.ResponseWriter, r *http.Request) {
	d := randomDonation()
	a.mu.Lock()
	a.queue = append(a.queue, d)
	count := len(a.queue)
	a.mu.Unlock()

	writeJSON(w, 200, map[string]any{
		"message":  "Random donation added to queue",
		"count":    count,
		"donation": d,
	})
}

func (a *App) postAddRandomDonations(w http.ResponseWriter, r *http.Request) {
	// path ends with /:count
	n := 1
	if parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/"); len(parts) > 0 {
		if v, err := strconv.Atoi(parts[len(parts)-1]); err == nil {
			if v < 1 {
				v = 1
			}
			if v > 10 {
				v = 10
			}
			n = v
		}
	}
	donations := make([]model.Donation, 0, n)
	a.mu.Lock()
	for i := 0; i < n; i++ {
		d := randomDonation()
		// Ensure unique title like JS
		d.Title = fmt.Sprintf("donation-%d-%03d", time.Now().UnixMilli()+int64(i), rand.Intn(1000))
		a.queue = append(a.queue, d)
		donations = append(donations, d)
	}
	count := len(a.queue)
	a.mu.Unlock()

	writeJSON(w, 200, map[string]any{
		"message":   fmt.Sprintf("Added %d random donations", n),
		"count":     count,
		"donations": donations,
	})
}

func (a *App) postAddTestDonation(w http.ResponseWriter, r *http.Request) {
	d := model.Donation{
		Title:     fmt.Sprintf("test-%d", time.Now().UnixMilli()),
		Author:    "Test User",
		Amount:    5,
		Message:   "This is a test donation.",
		Source:    "test",
		CreatedAt: time.Now().UTC(),
	}
	a.mu.Lock()
	a.queue = append(a.queue, d)
	count := len(a.queue)
	a.mu.Unlock()

	writeJSON(w, 200, map[string]any{
		"message":  "Test donation added to queue",
		"count":    count,
		"donation": d,
	})
}

func (a *App) postAddDonation(w http.ResponseWriter, r *http.Request) {
	var d model.Donation
	if err := json.NewDecoder(r.Body).Decode(&d); err != nil {
		writeJSON(w, 400, map[string]any{"error": "Invalid JSON"})
		return
	}
	if d.Title == "" {
		d.Title = fmt.Sprintf("donation-%d", time.Now().UnixMilli())
	}
	if d.Source == "" {
		d.Source = "manual"
	}
	if d.CreatedAt.IsZero() {
		d.CreatedAt = time.Now().UTC()
	}
	a.mu.Lock()
	a.queue = append(a.queue, d)
	count := len(a.queue)
	a.mu.Unlock()

	writeJSON(w, 200, map[string]any{
		"message":  "model.Donation added to queue",
		"count":    count,
		"donation": d,
	})
}

func (a *App) postClearQueue(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	a.queue = a.queue[:0]
	count := len(a.queue)
	a.mu.Unlock()
	writeJSON(w, 200, map[string]any{
		"message": "Queue cleared",
		"count":   count,
	})
}

// ---- Companion config + test ----

func (a *App) postCompanionConfig(w http.ResponseWriter, r *http.Request) {
	var body map[string]any
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, 400, map[string]any{"success": false, "error": "Invalid JSON"})
		return
	}
	a.mu.Lock()
	for k, v := range body {
		a.companionConf[k] = v
	}
	conf := map[string]any{}
	for k, v := range a.companionConf {
		conf[k] = v
	}
	a.mu.Unlock()
	writeJSON(w, 200, map[string]any{"success": true, "config": conf})
}

func (a *App) getCompanionConfig(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	conf := map[string]any{}
	for k, v := range a.companionConf {
		conf[k] = v
	}
	a.mu.Unlock()
	writeJSON(w, 200, map[string]any{"success": true, "config": conf})
}

func (a *App) postCompanionTest(w http.ResponseWriter, r *http.Request) {
	// In JS this returns: { success: true, message: 'Companion test completed - check console for results', config: companion.config, testUrl: url }
	a.mu.Lock()
	conf := map[string]any{}
	for k, v := range a.companionConf {
		conf[k] = v
	}
	a.mu.Unlock()
	writeJSON(w, 200, map[string]any{
		"success": true,
		"message": "Companion test completed - check console for results",
		"config":  conf,
		"testUrl": "/api/bmac/companion/test",
	})
}

// ---- RSS endpoints with matching shapes ----

func (a *App) postRSSConfig(w http.ResponseWriter, r *http.Request) {
	var body map[string]any
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, 400, map[string]any{"success": false, "error": "Invalid JSON"})
		return
	}
	a.mu.Lock()
	if u, ok := body["url"].(string); ok {
		a.rss.url = u
		a.rss.config["feedUrl"] = u
	}
	if iv, ok := body["interval"].(float64); ok {
		a.rss.config["interval"] = int(iv)
	}
	conf := map[string]any{}
	for k, v := range a.rss.config {
		conf[k] = v
	}
	a.mu.Unlock()
	writeJSON(w, 200, map[string]any{"success": true, "config": conf})
}

func (a *App) postRSSStart(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	if a.rss.isPolling {
		a.mu.Unlock()
		writeJSON(w, 200, map[string]any{"success": true, "message": "RSS polling started"})
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	a.rss.cancel = cancel
	a.rss.isPolling = true
	interval := time.Duration(30) * time.Second
	if iv, ok := a.rss.config["interval"].(int); ok && iv > 0 {
		interval = time.Duration(iv) * time.Millisecond
	}
	a.mu.Unlock()

	go a.rssLoop(ctx, interval)
	writeJSON(w, 200, map[string]any{"success": true, "message": "RSS polling started"})
}

func (a *App) postRSSStop(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	if !a.rss.isPolling {
		a.mu.Unlock()
		writeJSON(w, 200, map[string]any{"success": true, "message": "RSS polling stopped"})
		return
	}
	a.rss.cancel()
	a.rss.isPolling = false
	a.mu.Unlock()
	writeJSON(w, 200, map[string]any{"success": true, "message": "RSS polling stopped"})
}

func (a *App) getRSSStatus(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	conf := map[string]any{}
	for k, v := range a.rss.config {
		conf[k] = v
	}
	isPolling := a.rss.isPolling
	processedCount := len(a.rss.processedItems)
	lastPubDate := a.rss.lastPubDate
	a.mu.Unlock()

	writeJSON(w, 200, map[string]any{
		"config":         conf,
		"isPolling":      isPolling,
		"processedCount": processedCount,
		"lastPubDate":    lastPubDate,
	})
}

func (a *App) postRSSTest(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	n, err := a.fetchRSSOnce(ctx)
	if err != nil {
		writeJSON(w, 200, map[string]any{"success": false, "error": err.Error(), "config": a.rss.config})
		return
	}
	writeJSON(w, 200, map[string]any{
		"success": true,
		"message": "RSS test completed - check console for details",
		"result":  map[string]any{"added": n},
	})
}

// ---- Health ----

func (a *App) health(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(200)
	_, _ = w.Write([]byte("ok"))
}

// ---------- Router ----------

func (a *App) Routes() http.Handler {
	mux := http.NewServeMux()

	// health
	mux.HandleFunc("/health", a.health)

	// queue
	mux.HandleFunc("/api/bmac/queue-count", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			a.getQueueCount(w, r)
			return
		}
		http.NotFound(w, r)
	})
	mux.HandleFunc("/api/bmac/queue-status", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			a.getQueueStatus(w, r)
			return
		}
		http.NotFound(w, r)
	})
	mux.HandleFunc("/api/bmac/show-next", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			a.postShowNext(w, r)
			return
		}
		http.NotFound(w, r)
	})
	mux.HandleFunc("/api/bmac/hide-current", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			a.postHideCurrent(w, r)
			return
		}
		http.NotFound(w, r)
	})
	mux.HandleFunc("/api/bmac/show-next-timed/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			a.postShowNextTimed(w, r)
			return
		}
		http.NotFound(w, r)
	})

	// add
	mux.HandleFunc("/api/bmac/add-random-donation", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			a.postAddRandomDonation(w, r)
			return
		}
		http.NotFound(w, r)
	})
	mux.HandleFunc("/api/bmac/add-random-donations/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			a.postAddRandomDonations(w, r)
			return
		}
		http.NotFound(w, r)
	})
	mux.HandleFunc("/api/bmac/add-test-donation", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			a.postAddTestDonation(w, r)
			return
		}
		http.NotFound(w, r)
	})
	mux.HandleFunc("/api/bmac/add-donation", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			a.postAddDonation(w, r)
			return
		}
		http.NotFound(w, r)
	})
	mux.HandleFunc("/api/bmac/clear-queue", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			a.postClearQueue(w, r)
			return
		}
		http.NotFound(w, r)
	})

	// companion
	mux.HandleFunc("/api/bmac/companion/config", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			a.getCompanionConfig(w, r)
		case http.MethodPost:
			a.postCompanionConfig(w, r)
		default:
			http.NotFound(w, r)
		}
	})
	mux.HandleFunc("/api/bmac/companion/test", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			a.postCompanionTest(w, r)
			return
		}
		http.NotFound(w, r)
	})

	// rss
	mux.HandleFunc("/api/bmac/rss/config", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			a.postRSSConfig(w, r)
			return
		}
		http.NotFound(w, r)
	})
	mux.HandleFunc("/api/bmac/rss/start", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			a.postRSSStart(w, r)
			return
		}
		http.NotFound(w, r)
	})
	mux.HandleFunc("/api/bmac/rss/stop", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			a.postRSSStop(w, r)
			return
		}
		http.NotFound(w, r)
	})
	mux.HandleFunc("/api/bmac/rss/status", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			a.getRSSStatus(w, r)
			return
		}
		http.NotFound(w, r)
	})
	mux.HandleFunc("/api/bmac/rss/test", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			a.postRSSTest(w, r)
			return
		}
		http.NotFound(w, r)
	})

	return withCORS(mux)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func parseSecondsFromPath(path string) (int, error) {
	// Expect path like /api/bmac/show-next-timed/8 or /api/bmac/add-random-donations/3
	parts := strings.Split(strings.Trim(path, "/"), "/")
	if len(parts) == 0 {
		return 0, errors.New("no parts")
	}
	last := parts[len(parts)-1]
	return strconv.Atoi(last)
}
