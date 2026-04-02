# polymarket-market-recorder

A lightweight 24/7 data recorder for Polymarket's BTC, ETH, SOL, BNB, XRP, and DOGE 5-minute up/down markets. Built in Go with a live full-screen terminal dashboard.

Records three data streams simultaneously:
- **Price ticks** every 5 seconds (Polymarket up/down prices + Binance CEX price)
- **Full order book depth** every 10 seconds for all token sides
- **Window boundaries** — final prices, winner, and CEX % change at every 5-minute boundary

Designed for backtesting trading strategies, analyzing spread patterns, detecting slippage, and building ML training datasets.

---

## Terminal Dashboard

```
  ╔══════════════════════════════════════════════╗
  ║  POLYMARKET MARKET RECORDER  ● LIVE          ║
  ╚══════════════════════════════════════════════╝
  BTC · ETH · SOL · BNB · XRP · DOGE   Wed Apr 01  23:38:00

  Window [================--------] 143s / 300s   OPEN

  ASSET    UP      DOWN    SPREAD    CEX PRICE     MOVE
  ----------------------------------------------------------
  BTC   *   68c      32c      36c    $ 83421.50  +0.41%
  ETH       55c      45c      10c    $  1821.30  +0.12%
  SOL       51c      49c       2c    $   134.55   flat
  BNB       62c      38c      24c    $   605.10  +0.28%
  XRP       57c      43c      14c    $     2.14  -0.05%
  DOGE      49c      51c       2c    $     0.185  flat

  ----------------------------------------------------------
  Stats:  1440 ticks  |  720 books  |  12 windows
  Data:   ticks:2.1MB    books:148.3MB   windows:312KB

  Ctrl+C to stop
```

- **`*`** flashes green next to an asset when a live price update arrives
- **Spread color** — green = wide (>20c, strong edge), yellow = medium, red = tight (<10c)
- **SNIPE ZONE** appears in the last 30 seconds of a window
- **CLOSING** appears in the final 10 seconds
- Redraws every 500ms with no flicker

---

## Data Format

All data stored as newline-delimited JSON (`.jsonl`) in `data/`.

### `data/ticks.jsonl` — Price snapshot every 5s
```json
{
  "t": 1775064300,
  "time": "14:25:00",
  "window": 1775064000,
  "ti": 300,
  "asset": "BTC",
  "up": 0.54,
  "dn": 0.46,
  "spread": 8,
  "cex": 83421.50,
  "cex_open": 83310.00
}
```

### `data/books.jsonl` — Full order book depth every 10s
```json
{
  "t": 1775064300,
  "window": 1775064000,
  "ti": 300,
  "asset": "BTC",
  "side": "up",
  "bid_levels": 12,
  "ask_levels": 9,
  "book": { "bids": [...], "asks": [...] }
}
```

### `data/windows.jsonl` — Window summary at every 5-minute boundary
```json
{
  "t": 1775064300,
  "window": 1775064000,
  "asset": "BTC",
  "final_up": 0.97,
  "final_dn": 0.03,
  "winner": "up",
  "cex_open": 83310.00,
  "cex_close": 83650.00,
  "cex_change_pct": 0.408
}
```

---

## Getting Started

### Requirements
- Go 1.21+
- Windows, macOS, or Linux
- Internet access (Polymarket CLOB WebSocket + Binance WebSocket)

### Install & Run
```bash
git clone https://github.com/brendanmroman/polymarket-market-recorder
cd polymarket-market-recorder
go mod tidy
go run main.go
```

Or build a binary:
```bash
# Windows
go build -o recorder.exe .
.\recorder.exe

# macOS / Linux
go build -o recorder .
./recorder
```

---

## Data Volume

Approximate storage per day:
| File | Size/day |
|---|---|
| ticks.jsonl | ~2 MB |
| books.jsonl | ~150 MB |
| windows.jsonl | ~300 KB |

Books are large due to full order book depth. Increase the `bookTimer` interval in `main.go` to reduce storage.

---

## Assets Tracked

| Asset | Polymarket Slug | Binance Pair |
|---|---|---|
| BTC | btc-updown-5m-{window} | BTCUSDT |
| ETH | eth-updown-5m-{window} | ETHUSDT |
| SOL | sol-updown-5m-{window} | SOLUSDT |
| BNB | bnb-updown-5m-{window} | BNBUSDT |
| XRP | xrp-updown-5m-{window} | XRPUSDT |
| DOGE | doge-updown-5m-{window} | DOGEUSDT |

---

## Use Cases

- **Backtesting** — replay historical spreads and CEX prices against any strategy
- **Slippage analysis** — use book depth snapshots to model real fill prices
- **Pattern detection** — find spread/CEX conditions that predict winners
- **ML training data** — structured time-series with labeled outcomes per window

---

## License

MIT
