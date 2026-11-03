import json
import sys
import time
from kafka import KafkaConsumer

topic, duration = sys.argv[1], int(sys.argv[2])
consumer = KafkaConsumer(topic, bootstrap_servers="localhost:9092", auto_offset_reset="latest")

lat, last = [], {}
processed = 0
first, end = float("inf"), 0
stop = time.time() + duration
while time.time() < stop:
    for records in consumer.poll(timeout_ms=500).values():
        for r in records:
            v = json.loads(r.value)
            lat.append(r.timestamp - v["send_ts"])  # timestamp - время записи в топик
            k = (v["key"], v["window"])
            if k in last:
                processed += v["cnt"] - last[k]
            last[k] = v["cnt"]
            first = min(first, r.timestamp)
            end = max(end, r.timestamp)

if not lat:
    sys.exit(f"{topic}: no records")
lat.sort()
p = lambda q: lat[int(q * (len(lat) - 1))]
print(f"{topic}: records={len(lat)} latency ms p50={p(0.5)} p95={p(0.95)} p99={p(0.99)} max={lat[-1]} "
      f"throughput={processed / ((end - first) / 1000):.0f} ev/s")
