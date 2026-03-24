# AI-Powered Fraud Detection MLOps Pipeline

> WARNING: Learning / Portfolio project. NOT production-ready. See DISCLAIMER.md.

A complete end-to-end MLOps platform for real-time fraud detection, built in 10 days on AWS.
Features a full ML platform stack plus a multi-LLM autonomous agent that monitors,
investigates, and self-heals the platform with no human intervention.

---

[![MIT License](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)
[![Python 3.11](https://img.shields.io/badge/python-3.11-blue.svg)](https://python.org)
[![Terraform](https://img.shields.io/badge/IaC-Terraform-purple.svg)](https://terraform.io)
[![K3s](https://img.shields.io/badge/K8s-K3s-orange.svg)](https://k3s.io)

---

## Table of Contents
- [What This Is](#what-this-is)
- [Architecture](#architecture)
- [Tech Stack](#tech-stack)
- [Key Results](#key-results)
- [Project Structure](#project-structure)
- [Quick Start](#quick-start)
- [Demo Walkthrough](#demo-walkthrough)
- [The Agentic Layer](#the-agentic-layer)
- [Cost Report](#cost-report)
- [Day-by-Day Build Log](#day-by-day-build-log)

---

## What This Is

A production-pattern MLOps system built on AWS using a cost-optimised
single-node Kubernetes cluster (K3s on a Spot instance). Covers every layer
of the MLOps stack:

| Layer | What's Built |
|---|---|
| **Data** | PaySim synthetic fraud dataset, Feast feature store, Parquet on S3 |
| **Training** | XGBoost model, MLflow experiment tracking and model registry |
| **Serving** | FastAPI REST API (fraud scoring), Flask webhook (alert bridge), Argo Rollouts canary deployment |
| **Orchestration** | Airflow DAGs for feature materialization and scheduled retraining |
| **Monitoring** | Prometheus metrics, Grafana dashboards, Loki logs |
| **Drift Detection** | Evidently AI statistical tests to Prometheus alerts (6 rules) |
| **Data Quality** | Great Expectations (25/25 validation gates) |
| **Agentic Layer** | LangGraph multi-LLM autonomous investigation agent |

---

## Architecture
```
+---------------------------------------------------------------------+
|                         AWS (us-east-2)                              |
|                                                                      |
|  +--------------------------------------------------------------+   |
|  |    t3.2xlarge Spot Instance (8 vCPU / 32GB) -- K3s           |   |
|  |                                                              |   |
|  |  +----------+  +----------+  +----------+  +------------+  |   |
|  |  |  MLflow  |  | Airflow  |  |  Feast   |  |  FastAPI   |  |   |
|  |  | :32001   |  | :32080   |  |  Redis   |  | fraud-api  |  |   |
|  |  +----------+  +----------+  +----------+  +------------+  |   |
|  |                                                              |   |
|  |  +----------+  +----------+  +----------+  +------------+  |   |
|  |  |Prometheus|  | Grafana  |  |   Loki   |  |  Evidently |  |   |
|  |  |Alertmgr  |  | :32000   |  |          |  |   Drift    |  |   |
|  |  +----+-----+  +----------+  +----------+  +------------+  |   |
|  |       | alert fires                                         |   |
|  |       v                                                     |   |
|  |  +----+-----+                                              |   |
|  |  |  Flask   |  webhook.py -- Alertmanager -> Agent bridge  |   |
|  |  | :32004   |                                              |   |
|  |  +----+-----+                                              |   |
|  |       | triggers investigation                             |   |
|  |                                                              |   |
|  |  +------------------------------------------------------+   |   |
|  |  |            LangGraph Multi-LLM Agent (19 nodes)      |   |   |
|  |  |  Triage:  Phi3/Ollama (local, $0)                    |   |   |
|  |  |  Investigate: Claude (hypothesis + synthesis)        |   |   |
|  |  |  Research:    Perplexity (web-grounded findings)     |   |   |
|  |  |  Data Sci:    Gemini (statistical drift analysis)    |   |   |
|  |  |  Operator:    GPT-5.4-mini (remediation plan)        |   |   |
|  |  |  Guardian:    Claude (safety gate: APPROVE/BLOCK)    |   |   |
|  |  |  Memory:      ChromaDB RAG + Redis fast-path cache   |   |   |
|  |  +------------------------------------------------------+   |   |
|  |                                                              |   |
|  |  +----------+  +----------+  +--------------------------+  |   |
|  |  |PayStream |  |  Argo    |  |   Great Expectations     |  |   |
|  |  | (demo)   |  | Rollouts |  |   25 validation gates    |  |   |
|  |  +----------+  +----------+  +--------------------------+  |   |
|  +--------------------------------------------------------------+   |
|                                                                      |
|  +----------+  +----------------------------------------------+    |
|  |   RDS    |  |  S3 Buckets (x5)                             |    |
|  | Postgres |  |  code-sync | mlflow | feature-store          |    |
|  | (always  |  |  raw-data  | ge-results                      |    |
|  |  on)     |  +----------------------------------------------+    |
|  +----------+                                                       |
+---------------------------------------------------------------------+
```

Key design decision: Persistent resources (VPC, RDS, S3, ECR, IAM) live
in a separate Terraform module and are never destroyed. The Spot instance
and its SSH key are ephemeral -- applied every morning, destroyed every
evening. This keeps costs at ~$0/hr overnight while preserving all data
and trained models.

---

## Tech Stack

| Category | Technology |
|---|---|
| **IaC** | Terraform (persistent + ephemeral split modules) |
| **Compute** | AWS EC2 t3.2xlarge Spot, K3s (lightweight Kubernetes) |
| **Storage** | AWS S3 (x5 buckets), AWS RDS PostgreSQL 15 |
| **Secrets** | AWS SSM Parameter Store (never in code) |
| **Feature Store** | Feast + Redis (online) + S3 Parquet (offline) |
| **Experiment Tracking** | MLflow + S3 artifact store |
| **Model** | XGBoost classifier (ROC-AUC 0.9995 on PaySim) |
| **Orchestration** | Apache Airflow 2.x |
| **Serving** | FastAPI + Uvicorn (fraud API), Flask (agent webhook) |
| **Canary Deployment** | Argo Rollouts |
| **Monitoring** | Prometheus + Grafana + Loki |
| **Drift Detection** | Evidently AI |
| **Data Quality** | Great Expectations |
| **Agent Framework** | LangGraph (StateGraph) |
| **LLMs** | Claude 3.5 Sonnet (Anthropic), Gemini 1.5 Pro (Google), GPT-5.4-mini (OpenAI), Perplexity Sonar, Phi3/Ollama (local -- $0) |
| **Vector DB** | ChromaDB |
| **Cache** | Redis (dedup + fast-path resolution) |
| **Container Registry** | AWS ECR (x3 repos) |

---

## Key Results

| Metric | Value |
|---|---|
| Model ROC-AUC | 0.9995 (PaySim synthetic data) |
| Serving latency (p99) | < 50ms |
| Agent investigation time | ~25 seconds (parallel LLM calls) |
| Redis cache hit (repeat alerts) | $0.00 cost, sub-millisecond |
| Drift detection to alert | < 60 seconds |
| Canary analysis | Automated -- Argo Rollouts |
| Data quality gates | 25/25 passing |
| Total 10-day build cost | ~$25-$40 (AWS + LLM APIs) |
| Deployment Automation | One command (./scripts/spinup.sh) |

---

## Project Structure
```
fraud-detection-mlops/
├── agents/
│   ├── mlops_agent.py         # 1822-line LangGraph agent (13 nodes)
│   └── webhook.py             # Flask webhook -- Prometheus to agent bridge
├── bootstrap/
│   └── bootstrap.sh           # Instance setup (K3s, Helm, Python, tools)
├── dags/
│   ├── feature_materialization_dag.py
│   └── model_training_dag.py
├── k8s/
│   ├── agents/                # ChromaDB, Ollama, webhook K8s manifests
│   ├── monitoring/            # Grafana dashboard JSON (platform + agent)
│   ├── paystream/             # PayStream traffic controller manifest
│   └── serving/               # FastAPI + Argo Rollouts manifests
├── ml/
│   ├── data/generate_parquet.py
│   ├── features/fraud_features.py
│   ├── serving/fraud_api.py
│   └── training/baseline_experiment.py
├── monitoring/
│   └── drift_detector.py
├── paystream/
│   └── paystream.py
├── requirements/
│   ├── requirements-mlops.txt
│   └── day5-agents.txt
├── scripts/
│   ├── spinup.sh              # Morning: sync code to S3 + terraform apply
│   ├── teardown.sh            # Evening: terraform destroy only
│   ├── deploy-platform.sh     # 1104-line full platform deploy on K3s
│   ├── update-secrets.sh      # Populate SSM Parameter Store
│   └── startup-health.sh      # Post-deploy health checks
├── DISCLAIMER.md
├── LICENSE
├── COST_REPORT.md
└── terraform/
    ├── persistent/            # VPC, RDS, S3, ECR, IAM -- apply once
    │   ├── main.tf
    │   └── terraform.tfvars.example
    └── ephemeral/             # Spot instance + SSH key -- daily cycle
        ├── main.tf
        └── terraform.tfvars.example
```

---

## Quick Start

### Prerequisites
- AWS account with appropriate IAM permissions
- AWS CLI configured (aws configure)
- Terraform >= 1.5
- macOS / Linux workstation

### 1. Clone the Repo
```bash
git clone https://github.com/YOUR_USERNAME/fraud-detection-mlops.git
cd fraud-detection-mlops
```

### 2. Set Your Credentials
```bash
cp terraform/persistent/terraform.tfvars.example terraform/persistent/terraform.tfvars
cp terraform/ephemeral/terraform.tfvars.example  terraform/ephemeral/terraform.tfvars

# Edit scripts/update-secrets.sh with your API keys and passwords, then:
./scripts/update-secrets.sh
```

All YOUR_* placeholders in scripts and Terraform files must be replaced
with real values in SSM before deploying. See update-secrets.sh.

### 3. Apply Persistent Infrastructure (Once Only)
```bash
cd terraform/persistent
terraform init
terraform apply
# Creates: VPC, RDS, S3 (x5), ECR (x3), IAM -- takes ~8 min
```

### 4. Morning Spin-up
```bash
./scripts/spinup.sh
# Syncs code to S3, applies Terraform, runs deploy-platform.sh
# Grafana: http://<IP>:32000  |  MLflow: http://<IP>:32001
# Takes ~20 min on first run
```

### 5. Evening Teardown
```bash
./scripts/teardown.sh
# Destroys Spot instance + SSH key. RDS/S3 untouched.
```

---

## Demo Walkthrough

### Scenario 1 -- Normal Operations
After spinup.sh completes, open Grafana and observe live PayStream
transactions being scored by the fraud detection model, feature freshness
indicators, and system health metrics.

### Scenario 2 -- Trigger Drift Detection
```bash
# Switch PayStream to attack mode -- injects high-frequency fraud patterns
curl -X POST http://<IP>:32003/mode/attack

# Evidently drift detector picks this up within 60 seconds
# Prometheus alert FraudRateAnomaly fires
# Agent webhook receives it and begins autonomous investigation
```

### Scenario 3 -- Watch the Agent Investigate
```bash
# Tail agent logs
kubectl logs -n mlops -l app=mlops-agent -f

# Or trigger manually
curl -X POST http://<IP>:32004/webhook \
  -H "Content-Type: application/json" \
  -d '{"alerts":[{"labels":{"alertname":"FraudRateAnomaly","severity":"critical"}}]}'
```

The agent runs through up to 19 nodes:

1.  alert_intake            -- deduplication check via Redis fingerprint
2.  context_collector       -- pulls live metrics from Prometheus, MLflow,
                               Evidently, Airflow, and Great Expectations
3.  memory_retriever        -- queries ChromaDB for similar past incidents
4.  triage                  -- 3-step cost cascade:
                               Step 1: Redis cache check     ($0.00 if HIT)
                               Step 2: ChromaDB similarity   ($0.00 if > 0.92)
                               Step 3: Phi3/Ollama local LLM ($0.00 always)
5.  fast_resolver           -- replays cached resolution (if triage fast-paths)
    -- OR (if COMPLEX alert, full pipeline runs) --
6.  investigator_initial    -- Claude forms initial hypothesis
7.  researcher              -- Perplexity runs web-grounded external research
8.  data_scientist          -- Gemini performs statistical drift analysis
                               (nodes 7 and 8 run in PARALLEL via LangGraph Send API)
9.  parallel_join           -- waits for both researcher + data_scientist
10. investigator_synthesis  -- Claude synthesizes root cause
                               (conflict detection if agents disagreed)
11. operator                -- GPT-5.4-mini generates remediation plan
                               with exact kubectl/python commands
12. guardian                -- Claude safety gate: APPROVE or BLOCK
                               (blocks if confidence < 0.70 or action irreversible)
13. executor                -- runs approved actions autonomously (dry-run safe)
    -- OR (if guardian blocks) --
14. human_escalation        -- packages full runbook for human intervention
15. verify                  -- re-queries Prometheus to confirm fix worked
16. post_fix_monitor        -- watches metrics for 5 min after fix
17. memory_writer           -- stores incident + resolution in ChromaDB
                               + writes fingerprint to Redis (24hr cache)
18. triage_retrospective    -- checks if Phi3 classification was correct
                               (self-improving loop)
19. incident_closer         -- emits structured JSON ticket
                               (JIRA/PagerDuty compatible format)

### Scenario 4 -- Redis Fast-Path Demo
```bash
# First hit: full investigation (~25 sec, ~$0.03 LLM cost)
curl -X POST http://<IP>:32004/webhook -d '...'

# Second hit within 24hrs: Redis cache ($0.00, sub-millisecond)
# Logs show: REDIS_HIT -- returning cached resolution
curl -X POST http://<IP>:32004/webhook -d '...'
```

---

## The Agentic Layer

The agent (agents/mlops_agent.py) is a LangGraph StateGraph with 19 nodes
and 5 LLMs, each assigned a role matched to its strengths:

| LLM | Role in Agent |
|---|---|
| Phi3 / Ollama (local) | Triage classification -- $0.00 per call |
| Claude (Anthropic) | Investigator (hypothesis + synthesis) + Guardian (safety gate) |
| Gemini (Google) | Data Scientist -- statistical drift analysis |
| Perplexity | Researcher -- web-grounded external research |
| GPT-5.4-mini (OpenAI) | Operator -- remediation plan + kubectl commands |
```
alert_intake
     |
context_collector (Prometheus + MLflow + Evidently + Airflow + GE)
     |
memory_retriever (ChromaDB -- loads similar past incidents)
     |
  TRIAGE (3-step cost cascade)
  |- Step 1: Redis cache check      -> fast_resolver  (HIT: $0.00)
  |- Step 2: ChromaDB similarity    -> fast_resolver  (sim > 0.92: $0.00)
  +- Step 3: Phi3/Ollama classify   -> fast_resolver  (SIMPLE: $0.00)
                                    -> full pipeline  (COMPLEX: paid LLMs)
                                           |
                               investigator_initial (Claude)
                               [hypothesis formation]
                                           |
                          +----------------+----------------+
                          |                                 |
                     researcher                      data_scientist
                    (Perplexity)                       (Gemini)
                    web research                  statistical analysis
                          |                                 |
                          +----------------+----------------+
                                           |
                                    parallel_join
                                           |
                              investigator_synthesis (Claude)
                              [root cause + conflict detection]
                                           |
                                  operator (GPT-5.4-mini)
                              [remediation plan + kubectl commands]
                                           |
                                   guardian (Claude)
                               [safety gate: APPROVE / BLOCK]
                                           |
                            +--------------+--------------+
                            |                             |
                         executor                 human_escalation
                     (autonomous fix)           (runbook for human)
                            |
                          verify
                     (re-query Prometheus)
                            |
                     post_fix_monitor
                     (watches metrics)
                            |
                    triage_retrospective
                   (was Phi3 correct? self-improving loop)
                            |
                      memory_writer
               (ChromaDB + Redis 24hr cache)
                            |
                     incident_closer
                  (structured JSON ticket)
                            |
                           END
```

Cost optimisation built into the design:
- Phi3/Ollama handles all triage locally -- $0.00 per call
- Redis fast-path skips all LLM calls for repeated alerts -- $0.00
- ChromaDB semantic cache skips investigation if similarity > 0.92
- Only novel, complex alerts reach the paid Claude/Gemini/Perplexity/GPT calls
- Typical full investigation cost: ~$0.02-$0.05

---

## Cost Report

See COST_REPORT.md for the full 10-day breakdown.
Total: ~$25-$40 for a complete MLOps platform + multi-LLM agent.

---

## Day-by-Day Build Log

| Day | What Was Built |
|---|---|
| Day 1 | Terraform IaC -- VPC, RDS, S3, ECR, IAM, K3s bootstrap |
| Day 2 | PaySim pipeline, Feast feature store, Redis online store, first MLflow run |
| Day 3 | XGBoost training (ROC-AUC 0.9995), MLflow registry, FastAPI, K8s deploy |
| Day 4 | Argo Rollouts canary, PayStream simulator, Great Expectations (25 gates) |
| Day 5 | Airflow DAGs (feature materialization + model retraining), Evidently drift |
| Day 6 | Prometheus alerting (6 rules), Grafana dashboards, Loki log aggregation |
| Day 7 | LangGraph agent, Ollama/Phi3 on K3s, ChromaDB RAG, Redis dedup |
| Day 8 | Prometheus -> webhook -> agent pipeline, confidence scoring, e2e demo |
| Day 9 | Conflict detection, incident_closer hardening, agent Grafana dashboard |
| Day 10 | GitHub sanitization, README, cost report, v1.0.0 tag |

---

## License

MIT -- see LICENSE

---

## Disclaimer

See DISCLAIMER.md for important notices on security, cost, data,
and intended use before running this project.

---

Built by Abhishek Datta | March 2026
