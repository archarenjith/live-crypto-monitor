import asyncio, json, time, sys, collections
from aiokafka import AIOKafkaConsumer, TopicPartition
from rich.live import Live
from rich.table import Table
from rich.panel import Panel
from rich.console import Group

BOOT = "localhost:29092"
TOPIC = "ticks.raw"
FEE = 0.10        # percent per side
SPIKE = 0.30      # percent move within 60 seconds
DOWN = 15         # seconds of silence = down
COINS = ["BTC", "PAXG"]
EXCH = ["binance", "coinbase", "kraken"]
TP = TopicPartition(TOPIC, 0)

last = {}
hist = collections.defaultdict(collections.deque)
rate = collections.defaultdict(collections.deque)
spikes = collections.deque(maxlen=6)
events = collections.deque(maxlen=8)
spiked_at = {}
S = {"kafka": True, "lag": 0, "newest": 0.0, "c": None}
HEALTH = {}

def log(msg):
    events.appendleft(time.strftime("%H:%M:%S") + "  " + msg)

def handle(raw):
    d = json.loads(raw)
    ex, sym, p, ts = d["exchange"], d["symbol"], d["price"], d["ts"]
    last[(ex, sym)] = (p, ts)
    S["newest"] = max(S["newest"], ts)
    rate[ex].append(ts)
    h = hist[(ex, sym)]
    h.append((ts, p))
    while h and h[0][0] < ts - 60:
        h.popleft()
    now = time.time()
    if now - ts < 5 and len(h) > 1 and h[0][0] < ts - 20:
        ch = (p - h[0][1]) / h[0][1] * 100
        if abs(ch) >= SPIKE and now - spiked_at.get((ex, sym), 0) > 60:
            spiked_at[(ex, sym)] = now
            spikes.appendleft(f"{time.strftime('%H:%M:%S')}  {sym} on {ex}  {ch:+.2f}% in 60s")
            log(f"SPIKE {sym} {ex} {ch:+.2f}%")

async def consume():
    while True:
        c = AIOKafkaConsumer(bootstrap_servers=BOOT, enable_auto_commit=False)
        try:
            await c.start()
            c.assign([TP])
            S["c"] = c
            S["kafka"] = True
            found = await c.offsets_for_times({TP: int((time.time() - 600) * 1000)})
            o = found.get(TP)
            if o:
                c.seek(TP, o.offset)
            else:
                await c.seek_to_end(TP)
            async for m in c:
                handle(m.value)
        except Exception as e:
            S["kafka"] = False
            log("consumer error: " + str(e)[:50])
        finally:
            S["c"] = None
            try:
                await c.stop()
            except Exception:
                pass
        await asyncio.sleep(3)

async def lagcheck():
    while True:
        await asyncio.sleep(5)
        c = S["c"]
        if not c:
            continue
        try:
            end = await asyncio.wait_for(c.end_offsets([TP]), 4)
            pos = await asyncio.wait_for(c.position(TP), 4)
            S["lag"] = end[TP] - pos
            S["kafka"] = True
        except Exception:
            S["kafka"] = False

def check_health():
    now = time.time()
    h = {}
    h["kafka broker"] = ("green", "OK") if S["kafka"] else ("red", "DOWN")
    age = now - S["newest"] if S["newest"] else 999
    if not S["kafka"]:
        h["producer"] = ("yellow", "unknown")
    elif age > DOWN:
        h["producer"] = ("red", "DOWN (no ticks %ds)" % min(age, 999))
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
                log(f"{k} DOWN")
                sys.stdout.write("\a")
            elif v[0] == "green":
                log(f"{k} recovered")
    HEALTH.clear()
    HEALTH.update(h)

def build():
    now = time.time()
    t = Table(title="LIVE PRICES", expand=True)
    for col in ["coin", "exchange", "price", "age", ""]:
        t.add_column(col)
    gaps = []
    for sym in COINS:
        fresh = {ex: last[(ex, sym)] for ex in EXCH if (ex, sym) in last and now - last[(ex, sym)][1] < 30}
        lo = min(fresh, key=lambda e: fresh[e][0]) if len(fresh) > 1 else None
        hi = max(fresh, key=lambda e: fresh[e][0]) if len(fresh) > 1 else None
        for ex in EXCH:
            if (ex, sym) in last:
                p, ts = last[(ex, sym)]
                tag = "[cyan]LOWEST[/]" if ex == lo else "[magenta]HIGHEST[/]" if ex == hi else ""
                t.add_row(sym, ex, f"{p:,.2f}", f"{now - ts:.0f}s", tag)
            else:
                t.add_row(sym, ex, "-", "-", "")
        if lo and hi:
            gap = (fresh[hi][0] - fresh[lo][0]) / fresh[lo][0] * 100
            need = FEE * 2
            if gap > need:
                v = f"[green]BEATS fees[/] (gap {gap:.3f}% vs {need:.2f}%)"
            else:
                v = f"[dim]no edge[/] (gap {gap:.3f}% vs {need:.2f}%)"
            gaps.append(f"{sym}: buy {lo}, sell {hi}: {v}")
        else:
            gaps.append(f"{sym}: waiting for 2+ fresh exchanges")
    ht = Table(title="PIPELINE HEALTH", expand=True)
    for col in ["part", "status", "msg/s"]:
        ht.add_column(col)
    for k, (col, txt) in HEALTH.items():
        extra = ""
        if k.endswith(" feed"):
            ex = k.split()[0]
            r = rate[ex]
            while r and r[0] < now - 10:
                r.popleft()
            extra = f"{len(r) / 10:.1f}"
        ht.add_row(k, f"[{col}]{txt}[/]", extra)
    return Group(
        t,
        Panel("\n".join(gaps), title=f"SPREAD vs FEES ({FEE}% per side)"),
        Panel("\n".join(spikes) or "none yet", title=f"SPIKES (>= {SPIKE}% in 60s)"),
        ht,
        Panel("\n".join(events) or "no events", title="EVENT LOG (Ctrl+C to quit)"),
    )

async def main():
    asyncio.create_task(consume())
    asyncio.create_task(lagcheck())
    with Live(build(), refresh_per_second=2, screen=True) as live:
        while True:
            check_health()
            live.update(build())
            await asyncio.sleep(1)

try:
    asyncio.run(main())
except KeyboardInterrupt:
    pass
