"""Local micro-benchmark of ingest/stream_finnhub_consumer.py's hot path (parse -> buffer -> flush to a file).

The consumer is one Python process on one WebSocket, so this is its ceiling before the network matters. It copies
the logic of on_message/flush; it doesn't import the script (that needs dbutils and a live socket).
"""
import json, random, tempfile, time, os

random.seed(1)
TRADES_PER_MSG = 10                      # Finnhub batches several trades per message
msgs = [json.dumps({"type": "trade", "data": [
    {"s": random.choice(["SPY", "QQQ", "XLK", "TLT"]), "p": 400 + random.random(), "v": random.randint(1, 500),
     "t": 1_760_000_000_000 + i * 7 + j, "c": ["1"]} for j in range(TRADES_PER_MSG)]}) for i in range(20_000)]

for flush_max in (500, 5000):
    d = tempfile.mkdtemp(); buf = []; files = 0; n = 0
    t0 = time.time()
    for m in msgs:
        msg = json.loads(m)
        for t in msg["data"]:
            buf.append({"symbol": t["s"], "price": t["p"], "volume": t.get("v"), "trade_time": t["t"], "conditions": t.get("c", [])})
        n += len(msg["data"])
        if len(buf) >= flush_max:
            with open(f"{d}/q_{files}.json", "w") as f:
                for row in buf:
                    f.write(json.dumps(row) + "\n")
            files += 1; buf = []
    dt = time.time() - t0
    print(f"FLUSH_MAX_MESSAGES={flush_max}: {n / dt:,.0f} trades/s, {len(msgs) / dt:,.0f} msgs/s, {files} files for {n:,} trades")
