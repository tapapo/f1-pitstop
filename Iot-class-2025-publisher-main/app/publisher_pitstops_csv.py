# app/publisher_pitstops_csv.py
import asyncio
import json
import os
import sys
import logging
from datetime import datetime

import pandas as pd
from aiomqtt import Client

# --- Windows event loop policy (for asyncio) ---
if sys.platform.lower() == "win32" or os.name.lower() == "nt":
    from asyncio import set_event_loop_policy, WindowsSelectorEventLoopPolicy
    set_event_loop_policy(WindowsSelectorEventLoopPolicy())

# --- Environment ---
from dotenv import load_dotenv
load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".env"))

MQTT_BROKER = os.getenv("MQTT_GATEWAY", os.getenv("MQTT_BROKER", "localhost"))
MQTT_TOPIC  = os.getenv("MQTT_TOPIC", "f1/pitstops")
MQTT_PORT   = int(os.getenv("MQTT_PORT", "1883"))
MQTT_QOS    = int(os.getenv("MQTT_QOS", "1"))
LOG_LEVEL   = os.getenv("LOG_LEVEL", "INFO").upper()
CSV_PATH    = os.getenv("CSV_PATH", os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data", "pitstops.csv"))
DELAY_SEC   = float(os.getenv("MQTT_DELAY_SEC", "5"))
UID         = os.getenv("UID", "6510301017")

logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format='[%(asctime)s] [%(levelname)s] %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)

# --- Columns for pitstops spread across 1..7 ---
PIT_LAP_COLS   = [f"PitLap{i}" for i in range(1, 8)]
PIT_TIME_COLS  = [f"PitStopTime{i}" for i in range(1, 8)]

# ---------- Helpers ----------
def _to_int(x):
    try:
        if pd.isna(x) or x == "":
            return None
        # handle floats that are actually ints in CSV (e.g., "12.0")
        xi = int(float(str(x).strip()))
        return xi
    except Exception:
        return None

def _norm_bool(v):
    """Normalize truthy/falsey strings/numbers into True/False/None."""
    if pd.isna(v):
        return None
    s = str(v).strip().lower()
    if s in {"true","1","yes","y"}:
        return True
    if s in {"false","0","no","n"}:
        return False
    if s.isdigit():
        return bool(int(s))
    return None

def _slug(s: str) -> str:
    """Safe id/name segment: keep alnum, replace others with underscore."""
    return "".join(ch if str(ch).isalnum() else "_" for ch in str(s))

def _ensure_required_columns(df: pd.DataFrame) -> pd.DataFrame:
    """
    เพิ่มคอลัมน์ที่ไม่มีให้ครบ พร้อมค่าเริ่มต้นที่สมเหตุสมผล:
      - ถ้ามี AvgPitStopTime_filled ใช้อันนี้เป็นหลัก
      - ถ้ามีแค่ AvgPitStopTime จะ map ไปที่ AvgPitStopTime_filled
      - ถ้าไม่มี HasPitStop ให้คำนวณจาก TotalPitStops หรือจาก pitlaps ที่ไม่ว่าง
      - ถ้าไม่มี Top10Position ให้ตั้งค่าเป็น Position ถ้า <= 10 มิฉะนั้นเป็น NaN
    """
    df = df.copy()
    df.columns = [str(c).strip() for c in df.columns]

    base_cols = [
        "Season","Round","Circuit","Driver","Constructor","Laps","Position",
        "TotalPitStops","HasPitStop","AvgPitStopTime_filled","AvgPitStopLap",
        "Top10Position"
    ]

    #  AvgPitStopTime_filled / AvgPitStopTime
    if "AvgPitStopTime_filled" not in df.columns:
        if "AvgPitStopTime" in df.columns:
            df["AvgPitStopTime_filled"] = df["AvgPitStopTime"]
        else:
            df["AvgPitStopTime_filled"] = pd.NA

    for c in PIT_LAP_COLS + PIT_TIME_COLS:
        if c not in df.columns:
            df[c] = pd.NA

    for c in base_cols:
        if c not in df.columns:
            # ค่า default เบื้องต้น
            if c in ["Season","Round","Laps","Position","TotalPitStops","AvgPitStopLap","Top10Position"]:
                df[c] = pd.NA
            elif c in ["HasPitStop"]:
                df[c] = pd.NA
            elif c in ["Circuit","Driver","Constructor"]:
                df[c] = pd.NA
            else:
                df[c] = pd.NA

    if "HasPitStop" in df.columns:
        def infer_has_pitstop(row):
            raw = row.get("HasPitStop")
            hb = _norm_bool(raw)
            if hb is not None:
                return hb
            tp = _to_int(row.get("TotalPitStops"))
            if tp is not None and tp > 0:
                return True
            for i in range(1, 8):
                if pd.notna(row.get(f"PitLap{i}")) and str(row.get(f"PitLap{i}")).strip() != "":
                    return True
            return False
        df["HasPitStop"] = df.apply(infer_has_pitstop, axis=1)
    else:
        df["HasPitStop"] = False

    def compute_top10(row):
        t10 = row.get("Top10Position")
        if not pd.isna(t10) and str(t10).strip() != "":
            return _to_int(t10)
        pos = _to_int(row.get("Position"))
        if pos is not None and pos <= 10:
            return pos
        return pd.NA
    df["Top10Position"] = df.apply(compute_top10, axis=1)

    return df

# ---------- Core: ONE ROW = ONE EVENT ----------
def load_rows(csv_path: str):
    """
    Read CSV and return a list of rows.
    Each returned item is ONE event (driver x race).
    All pitstops (1..7) are kept in payload['pitstops'] array.
    """
    # utf-8-sig helps when CSV is exported from Excel/Numbers
    df = pd.read_csv(csv_path, encoding="utf-8-sig")
    df = _ensure_required_columns(df)

    rows = []
    for _, r in df.iterrows():
        base = {
            "season": _to_int(r.get("Season")),
            "round": _to_int(r.get("Round")),
            "circuit": r.get("Circuit"),
            "driver": r.get("Driver"),
            "constructor": r.get("Constructor"),
            "laps": _to_int(r.get("Laps")),
            "position": _to_int(r.get("Position")),
            "total_pitstops": _to_int(r.get("TotalPitStops")) or 0,
            "has_pitstop": _norm_bool(r.get("HasPitStop")),
            "avg_pitstop_time": r.get("AvgPitStopTime_filled"),
            "avg_pitstop_lap": _to_int(r.get("AvgPitStopLap")),
            "Top10Position": _to_int(r.get("Top10Position")),
        }

        # เก็บ pitstops ลง array
        pitstops = []
        for i in range(1, 8):
            lap = r.get(f"PitLap{i}")
            ptime = r.get(f"PitStopTime{i}")
            if pd.notna(lap) and str(lap).strip() != "" and pd.notna(ptime) and str(ptime).strip() != "":
                li = _to_int(lap)
                if li is not None:
                    pitstops.append({"index": i, "pit_lap": li, "pit_time": str(ptime)})
        base["pitstops"] = pitstops

        rows.append(base)

    return rows

async def publish_rows(rows):
    """
    Publish ONE event per CSV row (driver x race).
    Keep all pitstops for that row inside payload.pitstops.
    """
    logging.info(f"Connecting to MQTT broker {MQTT_BROKER}:{MQTT_PORT} ...")
    async with Client(MQTT_BROKER, port=MQTT_PORT) as client:
        logging.info(f"Connected. Publishing to topic '{MQTT_TOPIC}' (QoS={MQTT_QOS})")
        for row in rows:
            # Stable id per row: season-round-driver
            rid = f"{row.get('season','')}-{row.get('round','')}-{_slug(row.get('driver',''))}"

            payload = {
                "id": rid,
                "name": f"race_{_slug(row.get('driver','unknown'))}_{row.get('season','')}_{row.get('round','')}",
                "place_id": row.get("circuit", "unknown"),
                "publisher_uid": UID,
                # "ingest_ts": int(datetime.utcnow().timestamp() * 1000),
                "payload": row,
            }

            msg = json.dumps(payload, ensure_ascii=False)
            await client.publish(topic=MQTT_TOPIC, payload=msg.encode(), qos=MQTT_QOS)
            logging.info(f"PUBLISHED: {msg}")
            await asyncio.sleep(DELAY_SEC)

# ---------- Entrypoint ----------
async def main():
    try:
        rows = load_rows(CSV_PATH)
        if not rows:
            logging.warning("No rows found in CSV.")
            return
        logging.info(f"Loaded {len(rows)} rows (one event per row) from '{CSV_PATH}'")
        await publish_rows(rows)
        logging.info("Done publishing all events.")
    except Exception as e:
        logging.exception(f"Failed: {e}")

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logging.info("Shutdown requested. Exiting...")
