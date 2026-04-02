# polymarket-market-recorder

A lightweight 24/7 data recorder for Polymarket's BTC, ETH, SOL, BNB, XRP, and DOGE 5-minute up/down markets. Built in Go with zero external dependencies beyond gorilla/websocket.

Records three data streams simultaneously:
- **Price ticks** every 5 seconds (Polymarket up/down prices + Binance CEX price)
- **Full order book depth** every 10 seconds for all token sides
- **Window boundaries** — final prices, winner, and CEX % change at every 5-minute boundary

Designed for backtesting trading strategies, analyzing spread patterns, detecting slippage, and building ML training datasets.

---

## Data Format

All data is stored as newline-delimited JSON (`.jsonl`) in the `data/` directory.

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
- Internet access (connects to Polymarket CLOB WebSocket + Binance WebSocket)

### Install & Run
```bash
git clone https://github.com/brendanmroman/polymarket-market-recorder
cd polymarket-market-recorder
go mod tidy
go run main.go
```

Or build a binary:
```bash
go build -o recorder .
./recorder
```

### Output
```
=== MARKET RECORDER ===
Recording: BTC ETH SOL BNB XRP DOGE
Ticks: every 5s | Books: every 10s

[14:25:00] === WINDOW 1775064000 === ticks:1440 books:720 windows:12
  BTC: Up 54c / Down 46c
  ETH: Up 61c / Down 39c
  ...
```

---

## Data Volume

Approximate storage usage per day:
| File | Size/day |
|---|---|
| ticks.jsonl | ~2 MB |
| books.jsonl | ~150 MB |
| windows.jsonl | ~300 KB |

Books are large due to full order book depth. If storage is a concern, increase the book snapshot interval in `main.go` (`bookTimer`).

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
- **ML training data** — structured time-series data with labeled outcomes

---

## License

MIT
