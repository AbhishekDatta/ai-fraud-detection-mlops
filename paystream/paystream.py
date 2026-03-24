"""
PayStream — Synthetic Payment Transaction Simulator
=====================================================
Generates realistic PaySim-style transactions and scores each one
against the FastAPI fraud detection endpoint in real time.

Traffic Controller modes (set via /mode endpoint or MODE env var):
  normal   — 98% legit, 2% fraud   (baseline)
  drift    — shifts transaction type distribution toward TRANSFER/CASH_OUT
  attack   — burst of obvious fraud patterns (high amount, empty accounts)
  degraded — injects missing/bad features to test data quality gates

Run: python paystream.py
UI:  http://<host>:8001  (traffic controller dashboard)
"""

import asyncio
import logging
import os
import random
import time
import uuid
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Optional

import httpx
import uvicorn
from fastapi import FastAPI
from fastapi.responses import HTMLResponse, JSONResponse
from prometheus_client import (
    Counter, Histogram, Gauge, generate_latest,
    CONTENT_TYPE_LATEST, REGISTRY
)
from fastapi.responses import PlainTextResponse

# =============================================================================
# LOGGING
# =============================================================================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
log = logging.getLogger("paystream")

# =============================================================================
# PROMETHEUS METRICS
# =============================================================================
def _metric(cls, name, desc, labels=None, **kw):
    try:
        return cls(name, desc, labels, **kw) if labels else cls(name, desc, **kw)
    except ValueError:
        return REGISTRY._names_to_collectors.get(name) or \
               REGISTRY._names_to_collectors.get(name + "_total")

TXN_GENERATED   = _metric(Counter, "paystream_transactions_total",
                           "Transactions generated", ["mode", "type"])
TXN_FRAUD_SENT  = _metric(Counter, "paystream_fraud_sent_total",
                           "Fraud transactions sent")
TXN_LEGIT_SENT  = _metric(Counter, "paystream_legit_sent_total",
                           "Legit transactions sent")
API_LATENCY     = _metric(Histogram, "paystream_api_latency_seconds",
                           "FastAPI call latency",
                           buckets=[0.005,0.01,0.025,0.05,0.1,0.25,0.5,1.0])
FRAUD_DETECTED  = _metric(Counter, "paystream_fraud_detected_total",
                           "Transactions flagged as fraud by API")
FRAUD_MISSED    = _metric(Counter, "paystream_fraud_missed_total",
                           "Known fraud NOT flagged by API")
FALSE_POSITIVES = _metric(Counter, "paystream_false_positives_total",
                           "Legit transactions flagged as fraud")
CURRENT_RPS     = _metric(Gauge, "paystream_current_rps",
                           "Current transactions per second")
FRAUD_RATE      = _metric(Gauge, "paystream_fraud_rate_percent",
                           "Current fraud injection rate percent")
MODE_GAUGE      = _metric(Gauge, "paystream_mode",
                           "Current traffic mode (0=normal,1=drift,2=attack,3=degraded)",
                           ["mode_name"])

# =============================================================================
# TRAFFIC CONTROLLER STATE
# =============================================================================
@dataclass
class TrafficState:
    mode: str          = "normal"
    rps: float         = 2.0       # transactions per second
    running: bool      = False
    total_sent: int    = 0
    fraud_sent: int    = 0
    fraud_detected: int = 0
    false_positives: int = 0
    errors: int        = 0
    start_time: float  = field(default_factory=time.time)

state = TrafficState()

# =============================================================================
# TRANSACTION GENERATORS
# Each mode generates transactions with different statistical properties
# to trigger different platform responses.
# =============================================================================
FRAUD_API_URL = os.getenv("FRAUD_API_URL", "http://fraud-api.mlops.svc.cluster.local:8000")

def _account_id(prefix="C"):
    return f"{prefix}{random.randint(1_000_000, 9_999_999)}"

def make_normal_transaction() -> dict:
    """98% legit, 2% fraud — baseline PaySim distribution"""
    is_fraud = random.random() < 0.02
    txn_type = random.choice(["PAYMENT","PAYMENT","PAYMENT","TRANSFER","CASH_OUT","DEBIT"])

    if is_fraud and txn_type in ("TRANSFER", "CASH_OUT"):
        amount = random.uniform(100_000, 500_000)
        old_bal = amount
        new_bal = 0.0
    else:
        amount  = random.lognormvariate(9, 2)
        old_bal = random.uniform(amount, amount * 3)
        new_bal = old_bal - amount

    return {
        "transaction_id":  str(uuid.uuid4()),
        "amount":          round(amount, 2),
        "oldbalanceOrg":   round(old_bal, 2),
        "newbalanceOrig":  round(max(new_bal, 0), 2),
        "oldbalanceDest":  round(random.uniform(0, 100_000), 2),
        "newbalanceDest":  round(random.uniform(0, 200_000), 2),
        "transaction_type": txn_type,
        "step":            int(time.time() / 3600) % 744,
        "_is_fraud":       is_fraud,  # ground truth (stripped before API call)
    }

def make_drift_transaction() -> dict:
    """
    Drift mode: shifts distribution toward TRANSFER/CASH_OUT.
    Simulates a change in merchant category mix or customer behaviour.
    Evidently AI should detect this distribution shift and trigger retraining.
    """
    is_fraud = random.random() < 0.05   # slightly elevated fraud rate
    # Heavy skew toward fraud-prone transaction types
    txn_type = random.choice(["TRANSFER","TRANSFER","TRANSFER","CASH_OUT","CASH_OUT","PAYMENT"])

    amount  = random.uniform(50_000, 400_000)  # larger amounts during drift
    old_bal = random.uniform(amount * 0.8, amount * 1.5)
    new_bal = old_bal - amount if not is_fraud else 0.0

    return {
        "transaction_id":  str(uuid.uuid4()),
        "amount":          round(amount, 2),
        "oldbalanceOrg":   round(old_bal, 2),
        "newbalanceOrig":  round(max(new_bal, 0), 2),
        "oldbalanceDest":  0.0,
        "newbalanceDest":  round(amount * random.uniform(0.5, 1.0), 2),
        "transaction_type": txn_type,
        "step":            int(time.time() / 3600) % 744,
        "_is_fraud":       is_fraud,
    }

def make_attack_transaction() -> dict:
    """
    Attack mode: burst of obvious fraud patterns.
    All transactions drain the source account via TRANSFER to a fresh
    zero-balance destination — the clearest fraud signal in PaySim.
    Grafana fraud rate panel should spike visibly.
    """
    amount = random.uniform(200_000, 800_000)
    return {
        "transaction_id":  str(uuid.uuid4()),
        "amount":          round(amount, 2),
        "oldbalanceOrg":   round(amount, 2),   # account exactly matches amount
        "newbalanceOrig":  0.0,                 # drained to zero
        "oldbalanceDest":  0.0,                 # fresh destination account
        "newbalanceDest":  0.0,                 # dest doesn't update (fraud signal)
        "transaction_type": "TRANSFER",
        "step":            int(time.time() / 3600) % 744,
        "_is_fraud":       True,
    }

def make_degraded_transaction() -> dict:
    """
    Degraded mode: injects edge cases — zero amounts, extreme values,
    unusual balance states. Tests data quality checks and model robustness.
    """
    degradation = random.choice(["zero_amount", "extreme_amount",
                                  "negative_balance", "normal"])
    if degradation == "zero_amount":
        amount, old_bal = 0.01, 1000.0
    elif degradation == "extreme_amount":
        amount, old_bal = 9_999_999.0, 9_999_999.0
    elif degradation == "negative_balance":
        amount, old_bal = 5000.0, 0.0
    else:
        amount  = random.lognormvariate(9, 2)
        old_bal = random.uniform(amount, amount * 3)

    return {
        "transaction_id":  str(uuid.uuid4()),
        "amount":          round(amount, 2),
        "oldbalanceOrg":   round(old_bal, 2),
        "newbalanceOrig":  round(max(old_bal - amount, 0), 2),
        "oldbalanceDest":  0.0,
        "newbalanceDest":  0.0,
        "transaction_type": random.choice(["TRANSFER","CASH_OUT","PAYMENT"]),
        "step":            int(time.time() / 3600) % 744,
        "_is_fraud":       False,
    }

GENERATORS = {
    "normal":   make_normal_transaction,
    "drift":    make_drift_transaction,
    "attack":   make_attack_transaction,
    "degraded": make_degraded_transaction,
}

MODE_VALUES = {"normal": 0, "drift": 1, "attack": 2, "degraded": 3}

# =============================================================================
# TRANSACTION SENDER
# Calls the FastAPI /predict endpoint and updates Prometheus metrics.
# =============================================================================
async def send_transaction(client: httpx.AsyncClient):
    generator = GENERATORS.get(state.mode, make_normal_transaction)
    txn = generator()
    ground_truth = txn.pop("_is_fraud", False)
    txn_type     = txn["transaction_type"]

    start = time.perf_counter()
    try:
        resp = await client.post(
            f"{FRAUD_API_URL}/predict",
            json=txn,
            timeout=5.0
        )
        latency = time.perf_counter() - start

        API_LATENCY.observe(latency)
        TXN_GENERATED.labels(mode=state.mode, type=txn_type).inc()
        state.total_sent += 1

        if resp.status_code == 200:
            result = resp.json()
            predicted_fraud = result.get("is_fraud", False)

            if ground_truth:
                state.fraud_sent += 1
                TXN_FRAUD_SENT.inc()
                if predicted_fraud:
                    state.fraud_detected += 1
                    FRAUD_DETECTED.inc()
                else:
                    FRAUD_MISSED.inc()
                    log.warning(f"MISSED FRAUD: {txn['transaction_id']} "
                                f"prob={result.get('fraud_probability',0):.3f}")
            else:
                TXN_LEGIT_SENT.inc()
                if predicted_fraud:
                    state.false_positives += 1
                    FALSE_POSITIVES.inc()
        else:
            state.errors += 1
            log.error(f"API error {resp.status_code}: {txn['transaction_id']}")

    except Exception as e:
        state.errors += 1
        log.error(f"Send error: {e}")

# =============================================================================
# TRAFFIC LOOP — runs as a background asyncio task
# =============================================================================
async def traffic_loop():
    log.info(f"Traffic loop starting — mode={state.mode} rps={state.rps}")
    async with httpx.AsyncClient() as client:
        while state.running:
            await send_transaction(client)
            CURRENT_RPS.set(state.rps)
            # Update mode gauge
            for m, v in MODE_VALUES.items():
                MODE_GAUGE.labels(mode_name=m).set(1 if m == state.mode else 0)
            await asyncio.sleep(1.0 / state.rps)

_traffic_task: Optional[asyncio.Task] = None

# =============================================================================
# FASTAPI APP — Traffic Controller UI + API
# =============================================================================
@asynccontextmanager
async def lifespan(app: FastAPI):
    global _traffic_task
    state.running = True
    _traffic_task = asyncio.create_task(traffic_loop())
    log.info("PayStream started")
    yield
    state.running = False
    if _traffic_task:
        _traffic_task.cancel()
    log.info("PayStream stopped")

app = FastAPI(title="PayStream Traffic Controller", lifespan=lifespan)

@app.get("/", response_class=HTMLResponse)
async def dashboard():
    """Traffic Controller dashboard — shows current state and mode buttons"""
    uptime = int(time.time() - state.start_time)
    fraud_rate = (state.fraud_sent / state.total_sent * 100) if state.total_sent > 0 else 0
    detection_rate = (state.fraud_detected / state.fraud_sent * 100) if state.fraud_sent > 0 else 0

    mode_colors = {"normal": "#28a745", "drift": "#ffc107",
                   "attack": "#dc3545", "degraded": "#6c757d"}
    current_color = mode_colors.get(state.mode, "#333")

    html = f"""<!DOCTYPE html>
<html>
<head>
  <title>PayStream Traffic Controller</title>
  <meta http-equiv="refresh" content="5">
  <style>
    body {{ font-family: monospace; background: #1a1a2e; color: #eee; padding: 30px; }}
    h1 {{ color: #00d4ff; }} h2 {{ color: #aaa; font-size: 14px; }}
    .stat {{ display: inline-block; background: #16213e; border-radius: 8px;
             padding: 15px 25px; margin: 8px; text-align: center; }}
    .stat-val {{ font-size: 28px; font-weight: bold; color: #00d4ff; }}
    .stat-lbl {{ font-size: 11px; color: #888; margin-top: 4px; }}
    .mode-btn {{ padding: 12px 24px; margin: 6px; font-size: 14px; font-weight: bold;
                 border: none; border-radius: 6px; cursor: pointer; color: white; }}
    .active {{ box-shadow: 0 0 15px 3px currentColor; }}
    .rps-input {{ background: #16213e; color: #eee; border: 1px solid #444;
                  padding: 8px 12px; font-size: 14px; border-radius: 6px; width: 80px; }}
    .mode-badge {{ background: {current_color}; color: white; padding: 4px 12px;
                   border-radius: 12px; font-size: 13px; font-weight: bold; }}
  </style>
</head>
<body>
  <h1>⚡ PayStream Traffic Controller</h1>
  <p>Mode: <span class="mode-badge">{state.mode.upper()}</span>
     &nbsp; RPS: <strong>{state.rps}</strong>
     &nbsp; Uptime: <strong>{uptime}s</strong></p>

  <div>
    <div class="stat"><div class="stat-val">{state.total_sent:,}</div>
      <div class="stat-lbl">TOTAL SENT</div></div>
    <div class="stat"><div class="stat-val">{fraud_rate:.1f}%</div>
      <div class="stat-lbl">FRAUD RATE</div></div>
    <div class="stat"><div class="stat-val">{detection_rate:.1f}%</div>
      <div class="stat-lbl">DETECTION RATE</div></div>
    <div class="stat"><div class="stat-val">{state.false_positives}</div>
      <div class="stat-lbl">FALSE POSITIVES</div></div>
    <div class="stat"><div class="stat-val">{state.errors}</div>
      <div class="stat-lbl">API ERRORS</div></div>
  </div>

  <h2>TRAFFIC MODE</h2>
  <form method="post" action="/mode" style="display:inline">
    <input type="hidden" name="mode" value="normal">
    <button class="mode-btn {'active' if state.mode=='normal' else ''}"
      style="background:#28a745">🟢 NORMAL</button></form>
  <form method="post" action="/mode" style="display:inline">
    <input type="hidden" name="mode" value="drift">
    <button class="mode-btn {'active' if state.mode=='drift' else ''}"
      style="background:#ffc107;color:#333">🟡 DRIFT</button></form>
  <form method="post" action="/mode" style="display:inline">
    <input type="hidden" name="mode" value="attack">
    <button class="mode-btn {'active' if state.mode=='attack' else ''}"
      style="background:#dc3545">🔴 ATTACK</button></form>
  <form method="post" action="/mode" style="display:inline">
    <input type="hidden" name="mode" value="degraded">
    <button class="mode-btn {'active' if state.mode=='degraded' else ''}"
      style="background:#6c757d">⚫ DEGRADED</button></form>

  <h2 style="margin-top:20px">SPEED</h2>
  <form method="post" action="/rps">
    <input class="rps-input" type="number" name="rps"
      value="{state.rps}" min="0.1" max="20" step="0.5">
    <button class="mode-btn" style="background:#0d6efd">Set RPS</button>
  </form>

  <p style="color:#555;font-size:11px;margin-top:20px">
    Auto-refreshes every 5s &nbsp;|&nbsp;
    <a href="/metrics" style="color:#555">Prometheus metrics</a> &nbsp;|&nbsp;
    <a href="/status" style="color:#555">JSON status</a>
  </p>
</body>
</html>"""
    return html

@app.post("/mode")
async def set_mode(mode: str = "normal"):
    if mode not in GENERATORS:
        return JSONResponse({"error": f"Unknown mode: {mode}"}, status_code=400)
    old_mode = state.mode
    state.mode = mode
    log.info(f"Mode changed: {old_mode} → {mode}")
    FRAUD_RATE.set({"normal": 2, "drift": 5, "attack": 95, "degraded": 0}[mode])
    return JSONResponse({"mode": mode, "previous": old_mode})

@app.post("/rps")
async def set_rps(rps: float = 2.0):
    rps = max(0.1, min(20.0, rps))
    state.rps = rps
    CURRENT_RPS.set(rps)
    return JSONResponse({"rps": rps})

@app.get("/status")
async def status():
    uptime = time.time() - state.start_time
    return {
        "mode":           state.mode,
        "rps":            state.rps,
        "running":        state.running,
        "total_sent":     state.total_sent,
        "fraud_sent":     state.fraud_sent,
        "fraud_detected": state.fraud_detected,
        "false_positives": state.false_positives,
        "errors":         state.errors,
        "uptime_seconds": round(uptime, 1),
        "fraud_api_url":  FRAUD_API_URL,
    }

@app.get("/metrics")
async def metrics():
    return PlainTextResponse(
        content=generate_latest(REGISTRY),
        media_type=CONTENT_TYPE_LATEST
    )

if __name__ == "__main__":
    uvicorn.run("paystream:app", host="0.0.0.0", port=8001,
                workers=1, log_level="info")
