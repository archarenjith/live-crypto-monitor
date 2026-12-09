import asyncio, json, time
import websockets
from aiokafka import AIOKafkaProducer

BOOT = "localhost:29092"
TOPIC = "ticks.raw"
counts = {}

async def emit(p, ex, sym, price):
    msg = {"exchange": ex, "symbol": sym, "price": float(price), "ts": time.time()}
    await p.send(TOPIC, json.dumps(msg).encode())
    counts[ex] = counts.get(ex, 0) + 1

async def binance(p):
    url = "wss://stream.binance.com:9443/stream?streams=btcusdt@trade/paxgusdt@trade"
    while True:
        try:
            async with websockets.connect(url) as ws:
                print("binance connected")
                async for raw in ws:
                    d = json.loads(raw)["data"]
                    sym = "BTC" if d["s"].startswith("BTC") else "PAXG"
                    await emit(p, "binance", sym, d["p"])
        except Exception as e:
            print("binance error:", e)
        await asyncio.sleep(3)

async def coinbase(p):
    url = "wss://ws-feed.exchange.coinbase.com"
    sub = {"type": "subscribe", "product_ids": ["BTC-USD", "PAXG-USD"], "channels": ["matches"]}
    while True:
        try:
            async with websockets.connect(url) as ws:
                await ws.send(json.dumps(sub))
                print("coinbase connected")
                async for raw in ws:
                    d = json.loads(raw)
                    if d.get("type") in ("match", "last_match"):
                        await emit(p, "coinbase", d["product_id"].split("-")[0], d["price"])
        except Exception as e:
            print("coinbase error:", e)
        await asyncio.sleep(3)

async def kraken(p):
    url = "wss://ws.kraken.com/v2"
    sub = {"method": "subscribe", "params": {"channel": "trade", "symbol": ["BTC/USD", "PAXG/USD"]}}
    while True:
        try:
            async with websockets.connect(url) as ws:
                await ws.send(json.dumps(sub))
                print("kraken connected")
                async for raw in ws:
                    d = json.loads(raw)
                    if d.get("channel") == "trade" and d.get("type") == "update":
                        for t in d["data"]:
                            await emit(p, "kraken", t["symbol"].split("/")[0], t["price"])
        except Exception as e:
            print("kraken error:", e)
        await asyncio.sleep(3)

async def stats():
    while True:
        await asyncio.sleep(5)
        print(time.strftime("%H:%M:%S"), "ticks sent so far:", dict(counts))

async def main():
    p = AIOKafkaProducer(bootstrap_servers=BOOT)
    await p.start()
    print("kafka producer started")
    try:
        await asyncio.gather(binance(p), coinbase(p), kraken(p), stats())
    finally:
        await p.stop()

asyncio.run(main())
