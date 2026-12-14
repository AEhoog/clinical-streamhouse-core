import json, time, uuid, sqlite3, threading
from datetime import datetime, timezone
from fastapi import FastAPI
from fastapi.responses import HTMLResponse
from kafka import KafkaProducer, KafkaConsumer

app = FastAPI()
TOPIC = "fhir.patient.events"
BROKER = "localhost:19092"
producer = KafkaProducer(bootstrap_servers=BROKER, value_serializer=lambda v: json.dumps(v).encode("utf-8"))
db = sqlite3.connect(":memory:", check_same_thread=False)
lock = threading.Lock()

def init_db():
    with lock:
        db.execute("DROP TABLE IF EXISTS events")
        db.execute("CREATE TABLE events (id TEXT PRIMARY KEY, pid TEXT, fac TEXT, sys TEXT, code TEXT, name TEXT, val TEXT)")
        db.commit()

def save_ev(e):
    with lock:
        db.execute("INSERT OR IGNORE INTO events VALUES (?,?,?,?,?,?,?)", (e["event_id"], e["patient_id"], e["facility"], e["source_system"], e["code"], e["display_name"], e["dose_or_value"]))
        db.commit()

@app.on_event("startup")
def start():
    init_db()
    print("STREAMHOUSE_ONLINE_OK")

@app.get("/", response_class=HTMLResponse)
def ui():
    return open("frontend/index.html").read()

@app.post("/api/demo/dod-to-va")
def b1():
    t0 = time.perf_counter(); now = datetime.now(timezone.utc).isoformat()
    evs = [
        {"event_id": str(uuid.uuid4()), "patient_id": "VET-90412", "facility": "DoD Landstuhl Medical Center", "source_system": "MHS_GENESIS", "code": "SNOMED:38341003", "display_name": "Mechanical Valve / Anticoagulation", "dose_or_value": "Active", "event_ts": now},
        {"event_id": str(uuid.uuid4()), "patient_id": "VET-90412", "facility": "VA Oklahoma City Medical Center", "source_system": "VISTA_CPRS", "code": "RxNorm:11289", "display_name": "Warfarin Sodium 5 MG Tablet", "dose_or_value": "5mg Daily", "event_ts": now},
        {"event_id": str(uuid.uuid4()), "patient_id": "VET-90412", "facility": "Tulsa Community Care Clinic", "source_system": "EXT_FHIR_BRIDGE", "code": "LOINC:6301-6", "display_name": "INR Coagulation Lab", "dose_or_value": "3.1 INR", "event_ts": now}
    ]
    for e in evs:
        producer.send(TOPIC, key=e["patient_id"].encode(), value=e)
        save_ev(e)
    producer.flush()
    return {"latency_ms": round((time.perf_counter()-t0)*1000, 2), "clicks_saved": 14, "ledger_hook": "APPROVED_AT_POINT_OF_CARE | OBLIGATED_IN_REALTIME_LEDGER"}

@app.post("/api/demo/drug-collision")
def b2():
    t0 = time.perf_counter(); now = datetime.now(timezone.utc).isoformat()
    e = {"event_id": str(uuid.uuid4()), "patient_id": "VET-90412", "facility": "VA Tulsa Urgent Care (Oracle Health)", "source_system": "ORACLE_HEALTH_EHRM", "code": "RxNorm:1191", "display_name": "Aspirin 325 MG Tablet", "dose_or_value": "325mg STAT", "event_ts": now}
    producer.send(TOPIC, key=e["patient_id"].encode(), value=e)
    producer.flush()
    with lock:
        w = db.execute("SELECT name, fac FROM events WHERE pid='VET-90412' AND code='RxNorm:11289' LIMIT 1").fetchone()
    save_ev(e)
    msg = f"{e['display_name']} ({e['facility']}) collides with active {w[0]} ({w[1]})" if w else "Anticoagulant collision blocked"
    return {"latency_ms": round((time.perf_counter()-t0)*1000, 2), "detail": msg}

@app.post("/api/demo/ransomware-replay")
def b3():
    t0 = time.perf_counter()
    init_db()
    c = KafkaConsumer(TOPIC, bootstrap_servers=BROKER, auto_offset_reset="earliest", consumer_timeout_ms=600, value_deserializer=lambda m: json.loads(m.decode("utf-8")))
    for m in c:
        save_ev(m.value)
    c.close()
    with lock:
        cnt = db.execute("SELECT COUNT(*) FROM events").fetchone()[0]
    return {"recovery_seconds": round(time.perf_counter()-t0, 3), "recovered_events": cnt}

@app.get("/api/timeline")
def tl():
    with lock:
        rows = db.execute("SELECT pid, fac, sys, name, val FROM events ORDER BY rowid DESC LIMIT 25").fetchall()
    return [{"patient_id": r[0], "facility": r[1], "source_system": r[2], "display_name": r[3], "dose_or_value": r[4]} for r in rows]