import asyncio, json, os, time, collections
from contextlib import asynccontextmanager
from aiokafka import AIOKafkaConsumer, TopicPartition
from fastapi import FastAPI, WebSocket, Request
from fastapi.responses import FileResponse

BOOT = "localhost:29092"
TOPIC = "ticks.raw"
DOWN = 15
COINS = ["BTC", "PAXG"]
EXCH = ["binance", "coinbase", "kraken"]
TP = TopicPartition(TOPIC, 0)
HERE = os.path.dirname(os.path.abspath(__file__))

cfg = {"spike": 0.30}
last = {}
hist = collections.defaultdict(collections.deque)
rate = collections.defaultdict(collections.deque)
spikes = collections.deque(maxlen=8)
events = collections.deque(maxlen=12)
spiked_at = {}
S = {"kafka": True, "lag": 0, "newest": 0.0, "c": None, "replay": True}
HEALTH = {}
clients = set()

def log(msg):
    events.appendleft(time.strftime("%H:%M:%S") + "  " + msg)

def handle(raw):
    d = json.loads(raw)
    ex, sym, p, ts = d["exchange"], d["symbol"], d["price"], d["ts"]
    now = time.time()
    last[(ex, sym)] = (p, ts)
    S["newest"] = max(S["newest"], ts)
    if now - ts < 15:
        rate[ex].append(ts)
    h = hist[(ex, sym)]
    if h and int(h[-1][0]) == int(ts):
        h[-1] = (ts, p)
    else:
        h.append((ts, p))
    while h and h[0][0] < ts - 3600:
        h.popleft()
    if now - ts < 5:
        S["replay"] = False
        ref = None
        for t0, p0 in reversed(h):
            if t0 <= ts - 45:
                if t0 >= ts - 90:
                    ref = p0
                break
        if ref:
            ch = (p - ref) / ref * 100
            if abs(ch) >= cfg["spike"] and now - spiked_at.get((ex, sym), 0) > 60:
                spiked_at[(ex, sym)] = now
                spikes.appendleft({"t": time.strftime("%H:%M:%S"), "sym": sym, "ex": ex, "ch": round(ch, 3)})
                log("SPIKE %s on %s %+.2f%%" % (sym, ex, ch))

async def consume():
    while True:
        c = AIOKafkaConsumer(bootstrap_servers=BOOT, enable_auto_commit=False)
        try:
            await c.start()
            c.assign([TP])
            S["c"] = c
            S["kafka"] = True
            found = await c.offsets_for_times({TP: int((time.time() - 3600) * 1000)})
            o = found.get(TP)
            if o:
                c.seek(TP, o.offset)
            else:
                await c.seek_to_end(TP)
            async for m in c:
                handle(m.value)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            S["kafka"] = False
            log("consumer error: " + str(e)[:60])
        finally:
            S["c"] = None
            try:
                await c.stop()
            except BaseException:
                pass
        await asyncio.sleep(3)

async def lagcheck():
    while True:
        await asyncio.sleep(3)
        c = S["c"]
        if not c:
            continue
        try:
            end = await asyncio.wait_for(c.end_offsets([TP]), 4)
            pos = await asyncio.wait_for(c.position(TP), 4)
            S["lag"] = max(0, end[TP] - pos)
            S["kafka"] = True
            if S["lag"] < 100:
                S["replay"] = False
        except Exception:
            S["kafka"] = False

DLOG = os.path.join(HERE, "downtime_log.jsonl")
HBF = os.path.join(HERE, ".heartbeat")
OUT = {}
HB = {"t": 0.0}

def read_outages():
    res = []
    try:
        with open(DLOG) as f:
            for line in f:
                try:
                    res.append(json.loads(line))
                except Exception:
                    pass
    except FileNotFoundError:
        pass
    return res

def add_outage(name, start, end):
    with open(DLOG, "a") as f:
        f.write(json.dumps({"name": name, "start": round(start, 1), "end": round(end, 1),
                            "dur": round(end - start, 1)}) + "\n")

def track_outages(h):
    now = time.time()
    for k, v in h.items():
        if v[0] == "red":
            OUT.setdefault(k, now)
        elif k in OUT:
            st = OUT.pop(k)
            if now - st >= 1:
                add_outage(k, st, now)
    if now - HB["t"] >= 5:
        HB["t"] = now
        try:
            with open(HBF, "w") as f:
                f.write(str(now))
        except Exception:
            pass

def startup_gap():
    try:
        with open(HBF) as f:
            last = float(f.read())
        now = time.time()
        if now - last > 30:
            add_outage("monitor server stopped", last, now)
    except Exception:
        pass

startup_gap()

def check_health():
    now = time.time()
    h = {}
    h["kafka broker"] = ("green", "OK") if S["kafka"] else ("red", "DOWN")
    age = now - S["newest"] if S["newest"] else 999
    if not S["kafka"]:
        h["producer"] = ("yellow", "unknown")
    elif S["replay"]:
        h["producer"] = ("yellow", "loading history")
    elif age > DOWN:
        h["producer"] = ("red", "DOWN (no ticks for %ds)" % min(age, 999))
    else:
        h["producer"] = ("green", "OK (%.0fs ago)" % age)
    for ex in EXCH:
        t = last.get((ex, "BTC"))
        a = now - t[1] if t else 999
        if h["producer"][0] != "green":
            h[ex + " feed"] = ("yellow", "unknown")
        elif a > DOWN:
            h[ex + " feed"] = ("red", "DOWN (silent %ds)" % min(a, 999))
        else:
            h[ex + " feed"] = ("green", "OK (%.0fs ago)" % a)
    lag = S["lag"]
    h["consumer lag"] = ("red" if lag > 5000 else "yellow" if lag > 500 else "green", str(lag))
    for k, v in h.items():
        old = HEALTH.get(k)
        if old and old[0] != v[0]:
            if v[0] == "red":
                log(k + " DOWN")
            elif old[0] == "red" and v[0] == "green":
                log(k + " recovered")
    track_outages(h)
    HEALTH.clear()
    HEALTH.update(h)

def snapshot():
    now = time.time()
    prices = {}
    for s in COINS:
        prices[s] = {ex: {"p": last[(ex, s)][0], "age": now - last[(ex, s)][1]}
                     for ex in EXCH if (ex, s) in last}
    health = []
    for k, (c, t) in HEALTH.items():
        r = None
        if k.endswith(" feed"):
            q = rate[k.split()[0]]
            while q and q[0] < now - 10:
                q.popleft()
            r = round(len(q) / 10, 1)
        health.append({"name": k, "color": c, "text": t, "rate": r})
    return {"prices": prices, "health": health, "spikes": list(spikes),
            "events": list(events), "spike_th": cfg["spike"], "replay": S["replay"]}

async def pusher():
    while True:
        try:
            check_health()
            msg = json.dumps(snapshot())
            for w in list(clients):
                try:
                    await w.send_text(msg)
                except Exception:
                    clients.discard(w)
        except Exception as e:
            print("pusher error:", e)
        await asyncio.sleep(1)

import urllib.request
FXF = os.path.join(HERE, "fx_cache.json")
FX = {"inr": None, "aed": 3.6725, "ts": 0}
try:
    with open(FXF) as _f:
        FX.update(json.load(_f))
except Exception:
    pass

def _fetch_fx():
    with urllib.request.urlopen("https://open.er-api.com/v6/latest/USD", timeout=8) as r:
        d = json.loads(r.read())
    if d.get("result") != "success":
        raise ValueError("bad response")
    return float(d["rates"]["INR"]), float(d["rates"].get("AED", 3.6725))

async def fx_loop():
    while True:
        wait = 3600
        try:
            rate, aed = await asyncio.to_thread(_fetch_fx)
            first = FX["inr"] is None
            FX["inr"], FX["aed"], FX["ts"] = rate, aed, time.time()
            with open(FXF, "w") as f:
                json.dump(FX, f)
            if first:
                log("USD/INR rate loaded: %.2f" % rate)
        except Exception as e:
            log("USD/INR fetch failed, using saved rate")
            wait = 300
        await asyncio.sleep(wait)

@asynccontextmanager
async def life(app):
    tasks = [asyncio.create_task(f()) for f in (consume, lagcheck, pusher, fx_loop)]
    yield
    for t in tasks:
        t.cancel()

app = FastAPI(lifespan=life)

@app.get("/")
async def index():
    return FileResponse(os.path.join(HERE, "index.html"))

@app.get("/api/history")
async def history(coin: str = "BTC", window: int = 900):
    now = time.time()
    start = now - window
    bucket = max(1, window // 240)
    out = {}
    for ex in EXCH:
        pts = {}
        for t, p in hist.get((ex, coin), []):
            if t >= start:
                pts[int(t // bucket) * bucket] = p
        out[ex] = [[k, v] for k, v in sorted(pts.items())]
    return out

ALOG = os.path.join(HERE, "alerts_log.jsonl")

@app.post("/api/alert-fired")
async def alert_fired(req: Request):
    d = await req.json()
    rec = {"ts": round(time.time(), 1), "coin": str(d.get("coin", ""))[:8],
           "dir": str(d.get("dir", ""))[:8], "target": float(d.get("target", 0)),
           "price": float(d.get("price", 0))}
    with open(ALOG, "a") as f:
        f.write(json.dumps(rec) + "\n")
    return {"ok": True}

@app.get("/api/alert-history")
async def alert_history():
    out = []
    cutoff = time.time() - 7 * 86400
    try:
        with open(ALOG) as f:
            for line in f:
                try:
                    r = json.loads(line)
                    if r["ts"] >= cutoff:
                        out.append(r)
                except Exception:
                    pass
    except FileNotFoundError:
        pass
    return out

import secrets
from fastapi import Depends, HTTPException
from fastapi.responses import PlainTextResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials

START = time.time()
_sec = HTTPBasic()

def admin_auth(c: HTTPBasicCredentials = Depends(_sec)):
    pw = os.environ.get("ADMIN_PASSWORD", "admin")
    ok = secrets.compare_digest(c.username.encode(), b"admin") and secrets.compare_digest(c.password.encode(), pw.encode())
    if not ok:
        raise HTTPException(status_code=401, detail="Wrong login", headers={"WWW-Authenticate": "Basic"})
    return True

def read_alerts():
    out = []
    try:
        with open(ALOG) as f:
            for line in f:
                try:
                    out.append(json.loads(line))
                except Exception:
                    pass
    except FileNotFoundError:
        pass
    return out

@app.get("/admin")
async def admin_page(_=Depends(admin_auth)):
    return FileResponse(os.path.join(HERE, "admin.html"))

@app.get("/api/admin/status")
async def admin_status(_=Depends(admin_auth)):
    snap = snapshot()
    now = time.time()
    return {"uptime": round(now - START), "tabs": len(clients), "kafka": S["kafka"], "lag": S["lag"],
            "newest_age": round(now - S["newest"], 1) if S["newest"] else None,
            "health": snap["health"], "events": snap["events"], "spikes": snap["spikes"],
            "spike_th": cfg["spike"], "alerts": read_alerts()[-200:][::-1],
            "outages": read_outages()[-200:][::-1],
            "open_outages": [{"name": k, "start": v} for k, v in OUT.items()]}

@app.post("/api/admin/config")
async def admin_config(req: Request, _=Depends(admin_auth)):
    d = await req.json()
    if "spike" in d:
        cfg["spike"] = max(0.01, float(d["spike"]))
        log("admin set spike threshold to %.2f%%" % cfg["spike"])
    return {"ok": True, "spike": cfg["spike"]}

@app.get("/api/admin/alerts.csv")
async def admin_csv(_=Depends(admin_auth)):
    rows = ["time,coin,direction,target,price_at_trigger"]
    for r in read_alerts():
        rows.append("%s,%s,%s,%s,%s" % (time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(r["ts"])), r["coin"], r["dir"], r["target"], r["price"]))
    return PlainTextResponse("\n".join(rows) + "\n", media_type="text/csv",
                             headers={"Content-Disposition": "attachment; filename=alerts.csv"})

@app.post("/api/admin/clear-alerts")
async def admin_clear(_=Depends(admin_auth)):
    open(ALOG, "w").close()
    log("admin cleared the alert log")
    return {"ok": True}

@app.get("/api/fx")
async def get_fx():
    return FX

@app.websocket("/ws")
async def ws(w: WebSocket):
    await w.accept()
    clients.add(w)
    try:
        while True:
            m = json.loads(await w.receive_text())
            if "spike" in m:
                cfg["spike"] = max(0.01, float(m["spike"]))
    except Exception:
        pass
    finally:
        clients.discard(w)
