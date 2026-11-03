import json
import random
import sys
import time
from kafka import KafkaProducer

rate = int(sys.argv[1]) if len(sys.argv) > 1 else 1000
limit = int(sys.argv[2]) if len(sys.argv) > 2 else 120
keys = [f"u{k}" for k in range(10)]

producer = KafkaProducer(bootstrap_servers="localhost:9092", linger_ms=5, batch_size=64 * 1024,
                         value_serializer=lambda v: json.dumps(v).encode())

start = time.time()
sent = late = 0
while True:
    now = time.time()
    if (limit > 0 and now - start >= limit) or (limit < 0 and sent >= -limit):
        break
    # 60 с активен, 30 с пауза
    active = [k for i, k in enumerate(keys) if (now + 9 * i) % 90 < 60]
    ts = int(now * 1000)
    if random.random() < 0.01:
        event_time = ts - random.randint(60_000, 90_000)  # опоздавшее
        late += 1
    else:
        event_time = ts - random.randint(0, 3000)
    producer.send("events", {"key": random.choice(active), "event_time": event_time, "send_ts": ts})
    sent += 1
    if rate and start + sent / rate > now:
        time.sleep(start + sent / rate - now)

producer.flush()
elapsed = time.time() - start
print(f"sent {sent} events ({late} late) in {elapsed:.1f} s, {sent / elapsed:.0f} ev/s")
