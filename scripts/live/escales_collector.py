import json, time
from datetime import datetime, timezone
from pathlib import Path
import requests
from confluent_kafka import Producer

cfg = json.load(open("config/config.json"))
TOPIC = "live.escales"
URL = "https://meri.digitraffic.fi/api/port-call/v1/port-calls"
HEADERS = {"Digitraffic-User": "ESPRIT-MasterBA-projet-escales"}
POLL_SECONDS = 300
SOURCE = "Source: Fintraffic / digitraffic.fi, license CC 4.0 BY"

STATE = Path("bronze/live/published_ids.txt")        # memory between restarts
STATE.parent.mkdir(parents=True, exist_ok=True)
published = set(STATE.read_text().split()) if STATE.exists() else set()
p = Producer({"bootstrap.servers": cfg["kafka_bootstrap"], "acks": "all"})


def flatten(pc):
    """One record per port call. Returns None if the call is not finished yet."""
    areas = pc.get("portAreaDetails") or []
    if not areas or any(a.get("ata") is None or a.get("atd") is None for a in areas):
        return None
    def lo(k): v = [a[k] for a in areas if a.get(k)]; return min(v) if v else None
    def hi(k): v = [a[k] for a in areas if a.get(k)]; return max(v) if v else None
    arr = next((i for i in (pc.get("imoInformation") or [])
                if i.get("imoGeneralDeclaration") == "Arrival"), {})
    return {
        "call_id": pc["portCallId"], "port": pc.get("portToVisit"),
        "prev_port": pc.get("prevPort"), "next_port": pc.get("nextPort"),
        "vessel_name": pc.get("vesselName"), "imo": pc.get("imoLloyds"),
        "vessel_type": pc.get("vesselTypeCode"), "nationality": pc.get("nationality"),
        "arrival_with_cargo": pc.get("arrivalWithCargo"),
        "eta": lo("eta"), "etd": hi("etd"), "ata": lo("ata"), "atd": hi("atd"),
        "n_port_areas": len(areas), "berth": areas[0].get("berthName"),
        "crew": arr.get("numberOfCrew"), "passengers": arr.get("numberOfPassangers"),
        "port_call_timestamp": pc.get("portCallTimestamp"),
    }


print("Collector started. Ctrl+C to stop.")
while True:
    try:
        r = requests.get(URL, headers=HEADERS, timeout=120)
        r.raise_for_status()
        calls = r.json().get("portCalls", [])
    except Exception as e:
        print("API error:", e)
        time.sleep(POLL_SECONDS)
        continue

    new = 0
    now = datetime.now(timezone.utc).isoformat()
    for pc in calls:
        rec = flatten(pc)
        if rec is None or str(rec["call_id"]) in published:
            continue
        msg = {"event_id": f"live:{rec['call_id']}", "run_id": "live", "scenario": "live",
               "published_at": now, "source": SOURCE, **rec}
        p.produce(TOPIC, key=str(rec["call_id"]), value=json.dumps(msg))
        published.add(str(rec["call_id"]))
        with open(STATE, "a") as f:
            f.write(str(rec["call_id"]) + "\n")
        new += 1
    p.flush()
    print(now, "| calls in API:", len(calls), "| new finished calls published:", new)
    time.sleep(POLL_SECONDS)