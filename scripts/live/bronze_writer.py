import json, time
from datetime import datetime, timezone
from pathlib import Path
from confluent_kafka import Consumer, KafkaException

cfg = json.load(open("config/config.json"))
c = Consumer({"bootstrap.servers": cfg["kafka_bootstrap"], "group.id": "bronze-live-v1",
              "auto.offset.reset": "earliest", "enable.auto.commit": False})
c.subscribe(["live.escales"])
out = Path("bronze/live"); out.mkdir(parents=True, exist_ok=True)
buf, last, total = [], time.time(), 0


def flush():
    global buf, last, total
    if buf:
        with open(out / "messages.jsonl", "a", encoding="utf-8") as f:
            f.write("\n".join(buf) + "\n")
        total += len(buf); buf = []
        try:
            c.commit(asynchronous=False)
        except KafkaException:
            pass
        print("Bronze lines written so far:", total)
    last = time.time()


try:
    while True:
        m = c.poll(1.0)
        if m is not None:
            if m.error():
                print(m.error())
            else:
                rec = {"received_at": datetime.now(timezone.utc).isoformat(),
                       "source": f"{m.topic()}[{m.partition()}]@{m.offset()}",
                       "raw": m.value().decode("utf-8", errors="replace")}
                buf.append(json.dumps(rec, ensure_ascii=False))
        if time.time() - last >= cfg["batch_seconds"]:
            flush()
except KeyboardInterrupt:
    pass
finally:
    flush(); c.close()