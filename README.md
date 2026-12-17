# Live Crypto Monitor

A lightweight, real-time monitor for **BTC** and **PAXG** (gold-backed token) prices across **Binance, Coinbase and Kraken**. Live trades flow through **Kafka** into a small **FastAPI** server and are shown on a live web page, with price alerts, spike detection, gold-unit conversion (ounce / gram / pavan, USD / INR / AED) and a separate **admin page** that tracks pipeline health and downtime.

No database is needed. The server rebuilds its last hour of history from Kafka on every start.

---

## Architecture

```
Binance ─┐
Coinbase ─┼─ WebSocket ─> producer.py ─> Kafka (topic: ticks.raw) ─> server.py ─┬─> Main page   (/)
Kraken  ─┘                                                                       └─> Admin page  (/admin)
```

| Stage | Component | Job |
|---|---|---|
| Source | Exchange public WebSocket APIs | Stream every BTC and PAXG trade live (no API key needed) |
| Collect | `producer.py` | Convert each trade to one standard message and publish it to Kafka. Reconnects automatically if a feed drops |
| Store | Kafka topic `ticks.raw` | Keeps messages in order, so the server can restart without losing data |
| Process | `server.py` | Reads Kafka, keeps the last hour in memory, detects spikes, checks spreads and pipeline health, records downtime, serves the pages |
| Show | `index.html`, `admin.html` | Live pages updated every second over a WebSocket |

A message in `ticks.raw` looks like:

```json
{"exchange": "binance", "symbol": "BTC", "price": 57110.0, "ts": 1765000000.123}
```

---

## Features

**Main page (`/`)**
- Live BTC and PAXG price per exchange, with quote age, lowest and highest marked
- Spread check: gap between exchanges versus trading fees ("beats fees" or "no edge")
- Spike detector: flags moves above a threshold within 60 seconds (default 0.30%)
- Live price chart per exchange (5m, 15m, 1h, 4h)
- Price alerts with banner and beep, saved in the browser and logged on the server with time and price
- Alert insights: collapsible panel with counts, busiest hour and an hourly chart
- PAXG gold display per ounce, gram or pavan (8 g), in USD, INR or AED, at 24K or 22K
- USD/INR and USD/AED rates fetched automatically (hourly), with a manual override

**Admin page (`/admin`, password protected)**
- Server uptime, open browser tabs, newest tick age, Kafka status and consumer lag
- Pipeline health lights: Kafka broker, producer, each exchange feed, consumer lag, with msg/s per feed
- Downtime history: when each part went down, when it recovered and for how long
- Alert log with CSV download and a clear button
- Spike threshold setting and event log

---

## Requirements

- Linux, macOS or Windows with WSL
- Python 3.9 or newer
- Docker, with a Kafka container named `kafka`
  - Kafka reachable from the host at `localhost:29092`
  - Inside the container, the broker is at `localhost:9092`
- Internet access (exchange feeds, the exchange-rate API, and the Chart.js CDN for the charts)

---

## Setup

```bash
mkdir -p ~/crypto-term && cd ~/crypto-term
python3 -m venv venv
source venv/bin/activate
pip install aiokafka websockets fastapi "uvicorn[standard]"
```

Place these files in the folder: `producer.py`, `server.py`, `index.html`, `admin.html`.

Create the Kafka topic (once):

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic ticks.raw --bootstrap-server localhost:9092
```

Optional: keep only one day of ticks in Kafka.

```bash
docker exec kafka /opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:9092 --alter --entity-type topics --entity-name ticks.raw --add-config retention.ms=86400000
```

---

## Run

```bash
# 1. Start Kafka
docker start kafka            # wait about 10 seconds

# 2. Activate the environment
cd ~/crypto-term
source venv/bin/activate

# 3. Start the producer (background)
pkill -f producer.py; nohup python -u producer.py > producer.log 2>&1 &

# 4. Start the web server
pkill -f uvicorn; sleep 2
uvicorn server:app --port 8000
```

Open:
- Main page: http://localhost:8000
- Admin page: http://localhost:8000/admin

### One-command start

```bash
cat > start.sh << 'EOF'
#!/bin/bash
cd ~/crypto-term
source venv/bin/activate
docker start kafka > /dev/null
sleep 8
pkill -f producer.py
pkill -f uvicorn
sleep 1
nohup python -u producer.py > producer.log 2>&1 &
sleep 3
uvicorn server:app --port 8000
EOF
chmod +x start.sh
./start.sh
```

### Stop

Press `Ctrl+C` in the uvicorn terminal, then:

```bash
pkill -f producer.py
```

---

## Configuration

| Setting | Where | Default |
|---|---|---|
| Admin username | fixed in `server.py` | `admin` |
| Admin password | environment variable `ADMIN_PASSWORD` | `admin` |
| Kafka address | `BOOT` in `producer.py` and `server.py` | `localhost:29092` |
| Topic | `TOPIC` in both files | `ticks.raw` |
| "Down" threshold | `DOWN` in `server.py` | 15 seconds (Kraken uses 45 if the fix is applied) |
| Spike threshold | header box or admin page | 0.30% in 60 seconds |
| Fee per side | header box | 0.10% |
| Web port | `--port` flag | 8000 |

Run with a custom admin password:

```bash
ADMIN_PASSWORD=yourpassword uvicorn server:app --port 8000
```

---

## Project files

| File | Purpose |
|---|---|
| `producer.py` | Collector: exchanges to Kafka |
| `server.py` | Consumer, calculations, health checks, API, page serving |
| `index.html` | Main page |
| `admin.html` | Admin page |
| `start.sh` | One-command start (optional) |
| `alerts_log.jsonl` | Created automatically: every fired alert |
| `downtime_log.jsonl` | Created automatically: every outage |
| `fx_cache.json` | Created automatically: last good exchange rates |
| `.heartbeat` | Created automatically: lets the server detect its own downtime |
| `producer.log` | Producer output when run in the background |

---

## HTTP and WebSocket endpoints

| Route | Auth | Purpose |
|---|---|---|
| `GET /` | none | Main page |
| `WS /ws` | none | Live snapshot pushed every second |
| `GET /api/history?coin=BTC&window=900` | none | Chart data |
| `POST /api/alert-fired` | none | Page reports a fired alert |
| `GET /api/alert-history` | none | Fired alerts for the insights panel (7 days) |
| `GET /api/fx` | none | Latest USD/INR and USD/AED rates |
| `GET /admin` | admin | Admin page |
| `GET /api/admin/status` | admin | Status, health, downtime, alerts |
| `POST /api/admin/config` | admin | Change the spike threshold |
| `GET /api/admin/alerts.csv` | admin | Download the alert log |
| `POST /api/admin/clear-alerts` | admin | Clear the alert log |

---

## How health is decided

| Part | Red when |
|---|---|
| Kafka broker | The server cannot reach Kafka |
| Producer | No new tick in Kafka for 15 seconds |
| Each exchange feed | No BTC tick from that exchange for 15 seconds |
| Consumer lag | The server falls far behind Kafka |
| Server link (main page) | The page loses its WebSocket connection |

If the producer is down, the feeds show amber ("unknown"), so a red feed means the producer is fine and only that exchange went quiet. Feed health uses BTC only, because PAXG trades too rarely.

---

## How the gold price is calculated

PAXG is backed by one troy ounce of gold (31.1035 g).

```
USD per gram  = PAXG price / 31.1035
USD per pavan = USD per gram x 8
value         = price x purity (1.0 for 24K, 0.916 for 22K) x exchange rate
```

This is the **international reference value**. Local shop prices add import duty, taxes and the jeweller's margin, so they are higher.

---

## Limitations

- Binance quotes BTC against USDT while Coinbase and Kraken use USD, so Binance sits slightly higher. The spread check is a rough guide, not real arbitrage (transfer time, withdrawal fees and order depth are ignored).
- PAXG trades rarely, so its quotes can be minutes old. The page accepts PAXG quotes up to 180 seconds and BTC quotes up to 30 seconds.
- Price alerts are checked by the open browser tab. A closed tab fires nothing, and two open tabs can log the same alert twice.
- No outlier filter and no strict message validation.
- State is in memory. History is as long as Kafka retention allows.
- Not trading advice. This is a monitor only and places no orders.

---

## Troubleshooting

| Problem | Fix |
|---|---|
| `python` or `uvicorn: command not found` | Run `source venv/bin/activate` first |
| Port 8000 already in use | `pkill -f uvicorn`, then start again |
| Page looks old after an update | Hard reload with `Ctrl+Shift+R` |
| Kafka light is red | Wait 10 seconds, or check `docker ps --filter name=kafka` |
| Producer log is empty | Run `python -u producer.py` in the foreground to see errors |
| Two producers running (double ticks) | `pkill -f producer.py`, then start one |
| Chart is empty | The Chart.js CDN is blocked or there is no internet |
| Rate box stays empty | No internet at first start; type a rate or wait for the hourly fetch |
| Check offsets in Kafka | `docker exec kafka /opt/kafka/bin/kafka-run-class.sh org.apache.kafka.tools.GetOffsetShell --bootstrap-server localhost:9092 --topic ticks.raw` |

---

## Possible improvements

- Move alert checking into the server so alerts fire with the browser closed
- Normalise USDT to USD and add an outlier filter
- Optional PostgreSQL or TimescaleDB for long-term history
- Email or Telegram notifications
- Shop premium % for local gold rates
- Docker Compose for the whole stack, and a system service to start on boot
- Tests and stronger authentication for the admin page

---

## Project history

The first version stored ticks in PostgreSQL through a `sink.py` and used Superset and Grafana for dashboards. That was too heavy for a laptop, so it was replaced by the current Kafka-only design with a custom page.
