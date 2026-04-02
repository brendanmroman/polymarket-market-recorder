package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/gorilla/websocket"
)

const (
	GAMMA_API  = "https://gamma-api.polymarket.com"
	CLOB_WS    = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
	BINANCE_WS = "wss://stream.binance.com:9443/ws"
	BOOK_API   = "https://clob.polymarket.com/book?token_id="
	TICK_FILE  = "data/ticks.jsonl"
	BOOK_FILE  = "data/books.jsonl"
	WINDOW_FILE = "data/windows.jsonl"
)

var ASSETS = map[string]string{"BTC": "btc", "ETH": "eth", "SOL": "sol", "BNB": "bnb", "XRP": "xrp", "DOGE": "doge"}
var RTDS = map[string]string{"BTC": "btcusdt", "ETH": "ethusdt", "SOL": "solusdt", "BNB": "bnbusdt", "XRP": "xrpusdt", "DOGE": "dogeusdt"}
var ORDER = []string{"BTC", "ETH", "SOL", "BNB", "XRP", "DOGE"}

type State struct {
	mu         sync.RWMutex
	BuyUp      map[string]float64
	BuyDown    map[string]float64
	CexPrice   map[string]float64
	CexOpen    map[string]float64
	Tokens     map[string][2]string // tokenID -> [asset, side]
	AssetTokens map[string][2]string // asset -> [upToken, dnToken]
	Window     int64
	TickCount  int64
	BookCount  int64
	WindowCount int64
}

var st = &State{
	BuyUp: make(map[string]float64), BuyDown: make(map[string]float64),
	CexPrice: make(map[string]float64), CexOpen: make(map[string]float64),
	Tokens: make(map[string][2]string), AssetTokens: make(map[string][2]string),
}

func nowU() int64     { return time.Now().UTC().Unix() }
func winStart() int64 { n := nowU(); return n - (n % 300) }
func tIn() int64      { return nowU() % 300 }

// ── Logging ────────────────────────────────────────────────────────────────

func appendLog(file string, data interface{}) {
	b, err := json.Marshal(data)
	if err != nil { return }
	f, err := os.OpenFile(file, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil { return }
	f.Write(append(b, '\n'))
	f.Close()
}

// ── Gamma discovery ────────────────────────────────────────────────────────

type GEvt struct{ Markets []GMkt `json:"markets"` }
type GMkt struct {
	Question, Slug, OutcomePrices, ClobTokenIds string
	Closed                                      bool
}

func discover() {
	ws := winStart()
	st.mu.Lock()
	st.Tokens = make(map[string][2]string)
	st.AssetTokens = make(map[string][2]string)
	st.mu.Unlock()

	for asset, pfx := range ASSETS {
		slug := fmt.Sprintf("%s-updown-5m-%d", pfx, ws)
		url := fmt.Sprintf("%s/events?slug=%s&limit=1", GAMMA_API, slug)
		resp, err := http.Get(url)
		if err != nil { continue }
		var evts []GEvt
		json.NewDecoder(resp.Body).Decode(&evts)
		resp.Body.Close()
		if len(evts) == 0 { continue }
		for _, m := range evts[0].Markets {
			if m.Closed { continue }
			var p, t []string
			json.Unmarshal([]byte(m.OutcomePrices), &p)
			json.Unmarshal([]byte(m.ClobTokenIds), &t)
			if len(t) < 2 { continue }
			up, dn := 0.5, 0.5
			if len(p) >= 2 { fmt.Sscanf(p[0], "%f", &up); fmt.Sscanf(p[1], "%f", &dn) }
			st.mu.Lock()
			st.BuyUp[asset] = up
			st.BuyDown[asset] = dn
			st.Tokens[t[0]] = [2]string{asset, "up"}
			st.Tokens[t[1]] = [2]string{asset, "down"}
			st.AssetTokens[asset] = [2]string{t[0], t[1]}
			st.mu.Unlock()
		}
	}
}

// ── Tick recorder ──────────────────────────────────────────────────────────

func recordTick() {
	st.mu.RLock()
	defer st.mu.RUnlock()

	ti := tIn()
	for _, a := range ORDER {
		up, dn := st.BuyUp[a], st.BuyDown[a]
		cex := st.CexPrice[a]
		if up == 0 && dn == 0 { continue }

		tick := map[string]interface{}{
			"t":      time.Now().Unix(),
			"time":   time.Now().Format("15:04:05"),
			"window": st.Window,
			"ti":     ti,
			"asset":  a,
			"up":     up,
			"dn":     dn,
			"spread": int((up - dn) * 100),
			"cex":    cex,
			"cex_open": st.CexOpen[a],
		}
		appendLog(TICK_FILE, tick)
		st.TickCount++
	}
}

// ── Book snapshot recorder ─────────────────────────────────────────────────

func recordBooks() {
	st.mu.RLock()
	tokens := make(map[string][2]string)
	for a, t := range st.AssetTokens { tokens[a] = t }
	window := st.Window
	st.mu.RUnlock()

	client := &http.Client{Timeout: 3 * time.Second}

	for _, a := range ORDER {
		t, ok := tokens[a]
		if !ok || t[0] == "" { continue }

		// Get UP book
		for _, side := range []int{0, 1} {
			resp, err := client.Get(BOOK_API + t[side])
			if err != nil { continue }
			var book map[string]interface{}
			json.NewDecoder(resp.Body).Decode(&book)
			resp.Body.Close()
			if book == nil { continue }

			sideName := "up"
			if side == 1 { sideName = "down" }

			// Count depth
			bids, _ := book["bids"].([]interface{})
			asks, _ := book["asks"].([]interface{})

			entry := map[string]interface{}{
				"t":      time.Now().Unix(),
				"window": window,
				"ti":     tIn(),
				"asset":  a,
				"side":   sideName,
				"bid_levels": len(bids),
				"ask_levels": len(asks),
				"book":   book,
			}
			appendLog(BOOK_FILE, entry)
			st.mu.Lock()
			st.BookCount++
			st.mu.Unlock()
		}
	}
}

// ── Window boundary recorder ───────────────────────────────────────────────

func recordWindowEnd() {
	st.mu.RLock()
	defer st.mu.RUnlock()

	for _, a := range ORDER {
		up, dn := st.BuyUp[a], st.BuyDown[a]
		cex := st.CexPrice[a]
		open := st.CexOpen[a]
		winner := "up"
		if dn > up { winner = "down" }

		entry := map[string]interface{}{
			"t":        time.Now().Unix(),
			"window":   st.Window,
			"asset":    a,
			"final_up": up,
			"final_dn": dn,
			"winner":   winner,
			"cex_open": open,
			"cex_close": cex,
		}
		if open > 0 {
			entry["cex_change_pct"] = (cex - open) / open * 100
		}
		appendLog(WINDOW_FILE, entry)
		st.WindowCount++
	}
}

// ── CLOB WebSocket ─────────────────────────────────────────────────────────

func clobLoop() {
	lastWindow := int64(0)
	tickTimer := time.NewTicker(5 * time.Second)
	bookTimer := time.NewTicker(10 * time.Second)
	defer tickTimer.Stop()
	defer bookTimer.Stop()

	for {
		ws := winStart()
		if ws != lastWindow {
			if lastWindow > 0 {
				recordWindowEnd()
			}
			fmt.Printf("\n[%s] === WINDOW %d === ticks:%d books:%d windows:%d\n",
				time.Now().Format("15:04:05"), ws, st.TickCount, st.BookCount, st.WindowCount)

			st.mu.Lock()
			st.Window = ws
			for a, p := range st.CexPrice { st.CexOpen[a] = p }
			st.mu.Unlock()

			discover()

			st.mu.RLock()
			for _, a := range ORDER {
				up, dn := st.BuyUp[a], st.BuyDown[a]
				if up > 0 || dn > 0 {
					fmt.Printf("  %s: Up %.0fc / Down %.0fc\n", a, up*100, dn*100)
				}
			}
			st.mu.RUnlock()
			lastWindow = ws
		}

		// Connect to CLOB WS
		st.mu.RLock()
		toks := make([]string, 0)
		for t := range st.Tokens { toks = append(toks, t) }
		st.mu.RUnlock()
		if len(toks) == 0 { time.Sleep(5 * time.Second); continue }

		conn, _, err := websocket.DefaultDialer.Dial(CLOB_WS, nil)
		if err != nil { time.Sleep(2 * time.Second); continue }
		conn.WriteJSON(map[string]interface{}{"assets_ids": toks, "type": "market", "custom_feature_enabled": true})

		for {
			if winStart() != ws { conn.Close(); break }

			// Check timers
			select {
			case <-tickTimer.C:
				recordTick()
			case <-bookTimer.C:
				go recordBooks()
			default:
			}

			// Read WS
			conn.SetReadDeadline(time.Now().Add(2 * time.Second))
			_, msg, err := conn.ReadMessage()
			if err != nil {
				if !strings.Contains(err.Error(), "timeout") && !strings.Contains(err.Error(), "i/o") { break }
				continue
			}

			var d map[string]interface{}
			json.Unmarshal(msg, &d)
			if d == nil { continue }

			evt, _ := d["event_type"].(string)
			aid, _ := d["asset_id"].(string)
			st.mu.Lock()
			if inf, ok := st.Tokens[aid]; ok {
				a, s := inf[0], inf[1]
				switch evt {
				case "last_trade_price":
					if p, ok := d["price"].(string); ok {
						var v float64
						fmt.Sscanf(p, "%f", &v)
						if v > 0.01 && v < 0.99 {
							if s == "up" { st.BuyUp[a] = v } else { st.BuyDown[a] = v }
						}
					}
				case "best_bid_ask":
					if p, ok := d["best_ask"].(string); ok {
						var v float64
						fmt.Sscanf(p, "%f", &v)
						if v > 0.01 {
							if s == "up" { st.BuyUp[a] = v } else { st.BuyDown[a] = v }
						}
					}
				}
			}
			if pcs, ok := d["price_changes"].([]interface{}); ok {
				for _, pc := range pcs {
					if m, ok := pc.(map[string]interface{}); ok {
						pa, _ := m["asset_id"].(string)
						if inf, ok := st.Tokens[pa]; ok {
							if ba, ok := m["best_ask"].(string); ok {
								var v float64
								fmt.Sscanf(ba, "%f", &v)
								if v > 0.01 {
									if inf[1] == "up" { st.BuyUp[inf[0]] = v } else { st.BuyDown[inf[0]] = v }
								}
							}
						}
					}
				}
			}
			st.mu.Unlock()

			// Display
			ti := tIn()
			tl := 300 - ti
			fmt.Printf("\r  [%s] %ds/%ds | ticks:%d books:%d | ", time.Now().Format("15:04:05"), ti, 300, st.TickCount, st.BookCount)
			st.mu.RLock()
			for _, a := range ORDER {
				up, dn := st.BuyUp[a], st.BuyDown[a]
				if up > 0 {
					fmt.Printf("%s:%d/%d ", a, int(up*100), int(dn*100))
				}
			}
			st.mu.RUnlock()
			if tl <= 30 { fmt.Print(" [SNIPE ZONE]") }
			fmt.Print("   ")
		}
	}
}

// ── Binance feed ───────────────────────────────────────────────────────────

func binanceFeed(sym, asset string) {
	url := BINANCE_WS + "/" + sym + "@aggTrade"
	for {
		c, _, err := websocket.DefaultDialer.Dial(url, nil)
		if err != nil { time.Sleep(3 * time.Second); continue }
		c.SetPongHandler(func(string) error { c.SetReadDeadline(time.Now().Add(30 * time.Second)); return nil })
		go func() {
			for { time.Sleep(20 * time.Second); c.WriteMessage(websocket.PingMessage, []byte{}) }
		}()
		for {
			c.SetReadDeadline(time.Now().Add(30 * time.Second))
			_, msg, err := c.ReadMessage()
			if err != nil { break }
			var d struct {
				Symbol string `json:"s"`
				Price  string `json:"p"`
			}
			if json.Unmarshal(msg, &d) != nil { continue }
			var price float64
			fmt.Sscanf(d.Price, "%f", &price)
			if price <= 0 { continue }
			st.mu.Lock()
			st.CexPrice[asset] = price
			st.mu.Unlock()
		}
		c.Close()
		time.Sleep(2 * time.Second)
	}
}

// ── Main ───────────────────────────────────────────────────────────────────

func main() {
	os.MkdirAll("data", 0755)

	fmt.Println("=== MARKET RECORDER ===")
	fmt.Println("Recording: BTC ETH SOL BNB XRP DOGE")
	fmt.Println("Ticks: every 5s | Books: every 10s")
	fmt.Printf("Data dir: %s\n\n", "data/")

	// Start Binance feeds
	for a, s := range RTDS {
		go binanceFeed(s, a)
	}

	// Start CLOB recorder
	go func() {
		for {
			func() {
				defer func() { recover() }()
				clobLoop()
			}()
			time.Sleep(2 * time.Second)
		}
	}()

	// Wait for exit
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	fmt.Printf("\n\nShutting down. Recorded %d ticks, %d books, %d windows\n",
		st.TickCount, st.BookCount, st.WindowCount)
}
