# app/main.py
import os
import re
import json
import logging
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

import joblib
import numpy as np
from dotenv import load_dotenv

# Online ML (River)
from river import preprocessing, metrics
from river.forest import ARFClassifier

# Kafka + Influx
from quixstreams import Application
from influxdb_client import InfluxDBClient, Point, WriteOptions

# ===================== ENV & LOGGING =====================
ENV_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".env")
load_dotenv(ENV_PATH, override=True)

def _getenv(key: str, default: str = "") -> str:
    v = os.getenv(key)
    return default if v is None else v.strip()

def _sanitize_topic(name: str) -> str:
    return re.sub(r"[^A-Za-z0-9._-]", "-", name or "")

log_level = getattr(logging, _getenv("LOG_LEVEL", "INFO").upper(), logging.INFO)
logging.basicConfig(
    level=log_level,
    format="[%(asctime)s] [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)

UID = _getenv("UID", "6510301014")

# Kafka
KAFKA_BROKER       = _getenv("KAFKA_BROKER", "localhost:9092")
KAFKA_INPUT_TOPIC  = _sanitize_topic(_getenv("KAFKA_INPUT_TOPIC", "f1-pitstops"))
KAFKA_OUTPUT_TOPIC = _sanitize_topic(_getenv("KAFKA_OUTPUT_TOPIC", "f1-top10-prediction"))

# Predict config
TOP_K        = int(_getenv("TOP_K", "10"))
LABEL_FIELD  = _getenv("LABEL_FIELD", "FinalPosition")
EXCLUDE_POS  = _getenv("EXCLUDE_POSITION", "1").lower() not in {"0", "false"}

# Model
MODEL_LOCATION     = _getenv("MODEL_LOCATION", "/app/pitstops_model.pkl")
SAVE_MODEL_EVERY_N = int(_getenv("SAVE_MODEL_EVERY_N", "50"))

# Influx
INFLUX_URL    = _getenv("INFLUX_URL", "")
INFLUX_TOKEN  = _getenv("INFLUX_TOKEN", "")
INFLUX_ORG    = _getenv("INFLUX_ORG", "")
INFLUX_BUCKET = _getenv("INFLUX_BUCKET", "")
MEAS_LIVE     = _getenv("INFLUX_MEASUREMENT_LIVE",  "f1_topk_prediction_live")
MEAS_EVENT    = _getenv("INFLUX_MEASUREMENT_EVENT", "f1_topk_prediction_event")

logging.info(f"ENV ⇒ broker='{KAFKA_BROKER}', in='{KAFKA_INPUT_TOPIC}', out='{KAFKA_OUTPUT_TOPIC}'")
logging.info(f"ENV ⇒ model='{MODEL_LOCATION}', save_every={SAVE_MODEL_EVERY_N}, exclude_position={EXCLUDE_POS}")
logging.info(f"ENV ⇒ influx='{INFLUX_URL}', org='{INFLUX_ORG}', bucket='{INFLUX_BUCKET}'")
logging.info(f"ENV ⇒ TOP_K={TOP_K}, LABEL_FIELD='{LABEL_FIELD}'")

# ===================== Influx Client =====================
influx_writer = None
try:
    if INFLUX_URL and INFLUX_TOKEN and INFLUX_ORG and INFLUX_BUCKET:
        influx_client = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG)
        influx_writer = influx_client.write_api(write_options=WriteOptions(batch_size=1, flush_interval=1))
        logging.info("✅ InfluxDB client initialized")
    else:
        logging.warning("⚠️ Influx env not fully set; Influx writes will be skipped.")
except Exception as e:
    logging.warning(f"⚠️ Influx init failed: {e}")

# ===================== Feature Utils =====================
EXCLUDE_KEYS_META_L = {
    "season", "rounds", "circuit", "driver", "constructor",
    "id", "name", "place_id", "publisher_uid", "timestamp", "date"
}
LABEL_KEYS_L    = {"top10position", "finalposition", "position", "positionorder", "finishposition"}
POSITION_KEYS_L = {"position", "finalposition", "positionorder", "finishposition", "top10position"}

def _to_float(x: Any) -> Optional[float]:
    try:
        if isinstance(x, bool): return float(int(x))
        s = str(x).strip()
        return None if s == "" else float(s)
    except Exception:
        return None

def _to_int(x: Any) -> Optional[int]:
    try:
        if isinstance(x, bool): return int(x)
        s = str(x).strip()
        return None if s == "" else int(float(s))
    except Exception:
        return None

def _norm_key(s: str) -> str:
    return re.sub(r"[\s_]+", "", str(s)).lower()

def get_any(sources: List[Dict[str, Any]], aliases: List[str]) -> Any:
    """Return first existing value by alias names (case/space/underscore-insensitive)."""
    for src in sources:
        if not isinstance(src, dict):
            continue
        lk = {_norm_key(k): k for k in src.keys()}
        for a in aliases:
            k = lk.get(_norm_key(a))
            if k is not None:
                return src.get(k)
    return None

def extract_position_for_label(payload: Dict[str, Any]) -> Optional[int]:
    candidates: List[str] = []
    if LABEL_FIELD:
        candidates.append(LABEL_FIELD)
    candidates += ["Top10Position", "FinalPosition", "Position", "PositionOrder", "FinishPosition"]
    lower_map = {k.lower(): k for k in payload.keys()}
    for k in candidates:
        key = lower_map.get(k.lower())
        if key is not None:
            v = _to_int(payload.get(key))
            if v is not None:
                return v
    return None

def topk_label(final_position: Any, k: int) -> Optional[int]:
    v = _to_int(final_position)
    return None if v is None else (1 if 1 <= v <= k else 0)

def pit_aggregates(pitstops: Any) -> Dict[str, float]:
    feats = {
        "pit_count": 0.0, "pit_time_mean": 0.0, "pit_time_min": 0.0, "pit_time_max": 0.0, "pit_time_std": 0.0,
        "first_pit_lap": 0.0, "last_pit_lap": 0.0,
        "fast_pit_ratio_under_23s": 0.0, "slow_pit_count_over_30s": 0.0,
        "stint_gap_1": 0.0, "stint_gap_2": 0.0, "stint_gap_3": 0.0,
        "stint_gap_4": 0.0, "stint_gap_5": 0.0, "stint_gap_6": 0.0
    }
    if not isinstance(pitstops, list) or not pitstops:
        return feats

    laps, times = [], []
    for p in pitstops:
        l, t = _to_int(p.get("pit_lap")), _to_float(p.get("pit_time"))
        if l and t and l > 0 and t > 0:
            laps.append(l); times.append(t)

    if not laps:
        return feats

    laps_sorted = sorted(laps)
    times_arr   = np.array(times, float)
    feats["pit_count"]  = float(len(laps))
    feats["pit_time_mean"] = float(np.mean(times_arr))
    feats["pit_time_min"]  = float(np.min(times_arr))
    feats["pit_time_max"]  = float(np.max(times_arr))
    feats["pit_time_std"]  = float(np.std(times_arr)) if len(times_arr) > 1 else 0.0
    feats["first_pit_lap"], feats["last_pit_lap"] = float(laps_sorted[0]), float(laps_sorted[-1])
    feats["fast_pit_ratio_under_23s"] = float(np.mean(times_arr < 23.0))
    feats["slow_pit_count_over_30s"]  = float(np.sum(times_arr > 30.0))
    gaps = [laps_sorted[i+1] - laps_sorted[i] for i in range(len(laps_sorted) - 1)]
    for k in range(6):
        feats[f"stint_gap_{k+1}"] = float(gaps[k]) if k < len(gaps) else 0.0
    return feats

def build_features(payload: Dict[str, Any]) -> Dict[str, float]:
    """Keep only numeric features (no leakage/meta) + add pit aggregates; replace NaN with 0.0."""
    x: Dict[str, float] = {}
    for k, v in payload.items():
        kl = k.lower()
        if kl in EXCLUDE_KEYS_META_L or kl in LABEL_KEYS_L:
            continue
        if EXCLUDE_POS and kl in POSITION_KEYS_L:
            continue
        fv = _to_float(v)
        if fv is not None and np.isfinite(fv):
            x[k] = fv
    x.update(pit_aggregates(payload.get("pitstops", [])))
    for kk, vv in list(x.items()):
        if vv is None or not np.isfinite(vv):
            x[kk] = 0.0
    return x

# ===================== Season/Rounds Extraction =====================
_SEASON_ROUNDS_PATTERNS = [
    re.compile(r"_(?P<season>\d{4})_(?P<rounds>\d{1,2})$"),  # ..._2011_1
    re.compile(r"_(?P<rounds>\d{1,2})$"),                    # ..._7
]

def extract_season_rounds_from_name(name: str) -> Tuple[Optional[int], Optional[int]]:
    if not name:
        return None, None
    s = str(name).strip()
    for pat in _SEASON_ROUNDS_PATTERNS:
        m = pat.search(s)
        if m:
            season = m.groupdict().get("season")
            rnd    = m.groupdict().get("rounds")
            return _to_int(season), _to_int(rnd)
    return None, None

def extract_season_rounds(sources: List[Dict[str, Any]]) -> Tuple[Optional[int], Optional[int]]:
    season = _to_int(get_any(sources, ["Season", "season"]))
    rnd    = _to_int(get_any(sources, ["rounds"]))  # คุณเปลี่ยนมาใช้ rounds แล้ว
    if season is not None and rnd is not None:
        return season, rnd
    for src in sources:
        nm = src.get("name")
        s2, r2 = extract_season_rounds_from_name(nm) if nm else (None, None)
        season = season if season is not None else s2
        rnd    = rnd    if rnd    is not None else r2
        if season is not None and rnd is not None:
            break
    return season, rnd

# ===================== Online Model =====================
def new_online_model():
    base = ARFClassifier(n_models=10, lambda_value=6, seed=42)
    return preprocessing.StandardScaler() | base

def is_river_model(obj: Any) -> bool:
    return hasattr(obj, "predict_proba_one") and hasattr(obj, "learn_one")

if os.path.exists(MODEL_LOCATION):
    try:
        _model = joblib.load(MODEL_LOCATION)
        model = _model if is_river_model(_model) else new_online_model()
        logging.info("✅ Loaded online model" if is_river_model(_model) else "⚠️ Reinitialized ARF (old model type)")
    except Exception as e:
        logging.warning(f"⚠️ Load model failed, re-init ARF: {e}")
        model = new_online_model()
else:
    model = new_online_model()
    logging.info("📦 Initialized new ARF online model")

metric_acc  = metrics.Accuracy()
total_seen  = 0
labeled_seen = 0

# ===================== Kafka App =====================
try:
    app = Application(
        broker_address=KAFKA_BROKER,
        loglevel="INFO",
        auto_offset_reset="earliest",
        state_dir=os.path.join(os.path.dirname(os.path.abspath(__file__)), "state"),
        consumer_group="predict-topk-river",
    )
    input_topic  = app.topic(KAFKA_INPUT_TOPIC, value_deserializer="json")
    producer     = app.get_producer()
    output_topic = app.topic(KAFKA_OUTPUT_TOPIC, value_serializer="json")
    logging.info(f"✅ Kafka ready: in='{KAFKA_INPUT_TOPIC}', out='{KAFKA_OUTPUT_TOPIC}'")
except Exception as e:
    logging.error(f"❌ Kafka init failed: {e}")
    raise

# ===================== Influx helpers =====================
def compose_influx_tags_fields(
    data: Dict[str, Any],
    payload: Dict[str, Any],
    pred: int,
    proba_1: float,
    ts_ms: int,
    final_pos: Optional[int],
    feature_count: int,
    online_acc: Optional[float],
) -> Tuple[Dict[str, str], Dict[str, float]]:
    sources = [payload, data]

    # Tags
    tags: Dict[str, str] = {
        "name": data.get("name", "model"),
        "place_id": data.get("place_id", "unknown"),
        "topk": str(TOP_K),
    }
    season, rnd = extract_season_rounds(sources)
    circ   = get_any(sources, ["Circuit", "circuit", "place_id"])
    driver = get_any(sources, ["Driver", "driver"])
    constr = get_any(sources, ["Constructor", "constructor"])

    if season is not None: tags["season"] = str(season)
    if rnd    is not None: tags["rounds"] = str(rnd)
    if circ   is not None: tags["circuit"] = str(circ)
    if driver is not None: tags["driver"] = str(driver)
    if constr is not None: tags["constructor"] = str(constr)

    # Fields
    fields: Dict[str, float] = {
        "topk_predicted": float(pred),
        "topk_proba": float(proba_1),
        "event_ts_ms": float(ts_ms),
        "feature_count": float(feature_count),
    }
    if final_pos is not None:
        fields["label_final_position"] = float(int(final_pos))
    if online_acc is not None:
        fields["online_acc_estimate"] = float(online_acc)

    # Optional numeric fields
    laps  = _to_int(get_any(sources, ["Laps", "laps"]))
    pos   = _to_int(get_any(sources, ["Position", "position", "FinalPosition", "finishposition", "PositionOrder"]))
    tps   = _to_int(get_any(sources, ["TotalPitStops", "total_pitstops"]))
    hasps = get_any(sources, ["HasPitStop", "has_pitstop"])
    apst  = get_any(sources, ["AvgPitStopTime_filled", "AvgPitStopTime", "avg_pitstop_time"])
    apsl  = get_any(sources, ["AvgPitStopLap", "avg_pitstop_lap"])
    top10 = _to_int(get_any(sources, ["Top10Position", "top10position"]))

    if laps  is not None: fields["laps"] = float(laps)
    if pos   is not None: fields["position"] = float(pos)
    if tps   is not None: fields["total_pitstops"] = float(tps)
    if hasps is not None:
        hv = _to_int(hasps) or int(_to_float(hasps) or 0)
        fields["has_pitstop"] = float(int(hv > 0))
    if (f := _to_float(apst)) is not None: fields["avg_pitstop_time_filled"] = float(f)
    if (v := _to_int(apsl)) is not None:   fields["avg_pitstop_lap"] = float(v)
    if top10 is not None:                  fields["top10position"] = float(top10)

    # Pit summaries
    pit_sum = pit_aggregates(payload.get("pitstops", []))
    for k in [
        "pit_count", "pit_time_mean", "pit_time_min", "pit_time_max", "pit_time_std",
        "first_pit_lap", "last_pit_lap", "fast_pit_ratio_under_23s", "slow_pit_count_over_30s"
    ]:
        fields[k] = float(pit_sum.get(k, 0.0))
    return tags, fields

# ===================== Handler =====================
def handle_message(data: Dict[str, Any]):
    """(1) build features → (2) predict → (3) learn if label → (4) Kafka out → (5) Influx out"""
    global total_seen, labeled_seen, model

    try:
        payload: Dict[str, Any] = data.get("payload", {}) or {}
        x = build_features(payload)

        # Predict
        pred, proba_1 = 0, 0.0
        try:
            proba_dict = model.predict_proba_one(x)
            if proba_dict:
                proba_1 = float(proba_dict.get(1, 0.0))
                pred    = int(proba_1 >= 0.5)
        except Exception as e:
            logging.warning(f"⚠️ predict_proba_one failed: {e}")

        # Label & time
        final_pos = extract_position_for_label(payload)
        y = topk_label(final_pos, TOP_K)
        ts_ms = _to_int(payload.get("timestamp")) or int(datetime.now(timezone.utc).timestamp() * 1000)
        ts = datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc)

        # Online learn (if label exists)
        if y is not None:
            try:
                model.learn_one(x, int(y))
                metric_acc.update(int(y), pred)
                labeled_seen += 1
            except Exception as e:
                logging.warning(f"⚠️ learn_one failed: {e}")

        total_seen += 1
        if labeled_seen > 0 and labeled_seen % SAVE_MODEL_EVERY_N == 0:
            try:
                joblib.dump(model, MODEL_LOCATION)
                logging.info(f"💾 Model saved: {MODEL_LOCATION} (labeled_seen={labeled_seen})")
            except Exception as e:
                logging.warning(f"⚠️ Save model failed: {e}")

        # Publisher top10position (real)
        top10pos_val = _to_int(get_any([payload, data], ["Top10Position", "top10position"]))

        # Kafka out (same schema)
        out_payload: Dict[str, Any] = {
            "topk": TOP_K,
            "topk_predicted": pred,
            "topk_proba": proba_1,
            "label_final_position": final_pos,
            "timestamp": ts_ms,
            "date": ts.isoformat(),
            "online_acc_estimate": float(metric_acc.get()) if labeled_seen > 0 else None,
        }
        if top10pos_val is not None:
            out_payload["top10position"] = int(top10pos_val)

        season_val, rounds_val = extract_season_rounds([payload, data])
        circuit_val = get_any([payload, data], ["Circuit", "circuit", "place_id"])

        result = {
            "id": data.get("id", ""),
            "name": data.get("name", ""),
            "place_id": data.get("place_id", ""),
            "publisher_uid": UID,
            "season": int(season_val) if season_val is not None else None,
            "rounds": int(rounds_val)  if rounds_val  is not None else None,
            "circuit": circuit_val if circuit_val is not None else None,
            "payload": out_payload,
        }

        try:
            producer.produce(
                topic=output_topic.name,
                key=(data.get("name") or "model"),
                value=json.dumps(result).encode(),
                timestamp=ts_ms,
            )
            if total_seen % 20 == 1:
                logging.info(f"📤 Kafka out '{KAFKA_OUTPUT_TOPIC}': pred={pred}, proba={proba_1:.3f}, y={y}")
        except Exception as e:
            logging.error(f"❌ Kafka produce failed: {e}")

        # Influx out
        if influx_writer:
            try:
                tags, fields = compose_influx_tags_fields(
                    data=data,
                    payload=payload,
                    pred=pred,
                    proba_1=proba_1,
                    ts_ms=ts_ms,
                    final_pos=final_pos,
                    feature_count=len(x),
                    online_acc=float(metric_acc.get()) if labeled_seen > 0 else None,
                )
                # LIVE (ingest time = now)
                p_live = Point(MEAS_LIVE)
                for k, v in tags.items():   p_live = p_live.tag(k, v)
                for k, v in fields.items(): p_live = p_live.field(k, v)
                influx_writer.write(bucket=INFLUX_BUCKET, org=INFLUX_ORG, record=p_live)

                # EVENT (event time = ts)
                p_event = Point(MEAS_EVENT)
                for k, v in tags.items():   p_event = p_event.tag(k, v)
                for k, v in fields.items(): p_event = p_event.field(k, v)
                influx_writer.write(bucket=INFLUX_BUCKET, org=INFLUX_ORG, record=p_event.time(ts))
            except Exception as e:
                logging.error(f"❌ Influx write failed: {e}")

    except Exception as e:
        logging.error(f"❌ Error processing message: {e}")

# ===================== RUN =====================
app.dataframe(input_topic).apply(handle_message)
logging.info(f"Connecting Kafka... '{KAFKA_BROKER}'")
logging.info(f"🚀 Listening: '{KAFKA_INPUT_TOPIC}'")
app.run()
