# Text Classification Proxy Experiment

## Overview

This project explores an intelligent proxy that batches and schedules text classification requests to a simulated ML server. The server accepts up to five strings per request, and processing time scales with the square of the longest string in the batch. Two traffic patterns are modeled:

- Pattern A: many short snippets in bursts
- Pattern B: larger blocks at steady intervals

The repo includes three proxy variants optimized for different goals (balanced, throughput, latency), a simulated classification server, simple client simulators, and lightweight test scripts.

## Project Structure

```
.
├── src/
│   ├── __init__.py
│   ├── server/
│   │   ├── __init__.py
│   │   └── classification_server.py         # FastAPI classification server
│   └── proxy/
│       ├── __init__.py
│       ├── base.py                          # Balanced proxy (fairness + batching)
│       ├── latency_optimized.py             # Latency-specialized proxy
│       └── throughput_optimized.py          # Throughput-specialized proxy
│
├── tests/
│   ├── __init__.py
│   ├── unit/
│   │   ├── __init__.py
│   │   ├── test_batching.py                 # Batching behavior demo
│   │   └── test_edge_cases.py               # Edge-case / stress demo
│   └── integration/
│       └── __init__.py
│
├── scripts/
│   └── simulate_clients.py                  # Traffic generator for patterns A/B
├── docs/
│   ├── CORRECTNESS_VALIDATION.md            # Observability & validation strategy
│   └── PROXY_COMPARISON.md                  # Proxy trade-off analysis
├── config/
│   └── environment.yaml                     # Conda environment definition
├── requirements.txt
├── setup.py
├── .gitignore
└── README.md
```

## Components

- Classification Server (`src/server/classification_server.py`)
  - FastAPI app exposing `POST /classify`
  - Accepts up to 5 strings in `{ "sequences": [str, ...] }`
  - Enforces one request at a time (returns 429 if busy)
  - Simulated latency: `(max_sequence_length ** 2) * 2e-3` seconds
  - Returns random results per sequence: `"code"` or `"not code"`

- Proxies
  - Balanced (`src/proxy/base.py`): per-client queues (A/B), weighted DRR fairness, longest-anchor and shortest-fill batching, backoff on 429, metrics endpoint
  - Throughput (`src/proxy/throughput_optimized.py`): global queue, larger coalescing window, minimum batch size target
  - Latency (`src/proxy/latency_optimized.py`): shortest-first batching, minimal coalescing, aggressive timeouts

- Endpoints (all proxies)
  - `POST /proxy_classify` with body `{ "sequence": "..." }` -> `{ "result": "code|not code|timeout|error" }`
  - `GET /metrics` ->
    - `requests_arrived_per_client` (dict)
    - `requests_completed_per_client` (dict)
    - `batch_sizes` (recent list)
    - `throughput_rps` (float)
    - `total_requests` (int)
    - `average_batch_size` (float)

## Running Locally

- `conda env create -f config/environment.yaml`
- `conda activate mercor_takehome`

2) Start the classification server (port 8001)
- `uvicorn src.server.classification_server:app --host 0.0.0.0 --port 8001`

3) Start one proxy (port 8000, choose one)
- Balanced: `uvicorn src.proxy.base:app --host 0.0.0.0 --port 8000`
- Throughput: `uvicorn src.proxy.throughput_optimized:app --host 0.0.0.0 --port 8000`
- Latency: `uvicorn src.proxy.latency_optimized:app --host 0.0.0.0 --port 8000`

4) Generate traffic
- `python scripts/simulate_clients.py` (mix of bursty A and steady B traffic)
- Or run demos:
  - `python tests/unit/test_batching.py`
  - `python tests/unit/test_edge_cases.py`

## Batching & Scheduling (at a glance)

- Balanced proxy (`src/proxy/base.py`)
  - Queues: two deques keyed by client id (A/B), assigned by prefix or sequence length
  - Fairness: weighted DRR (`client_weights = {'a': 55, 'b': 45}`, `QUANTUM_SIZE = 2`)
  - Batch formation: pick longest anchor from selected client, then fill with any requests no longer than the anchor (up to 5 total)
  - Coalescing/windowing: `T_COALESCE_MS = 5`, max wait per request `T_MAX_WAIT_MS = 50`
  - Server backoff on 429 with capped jittered exponential backoff; marks results `error` on final failure

- Throughput proxy
  - Single global queue; larger coalescing window; min batch size target
  - Prefers larger, denser batches; higher tail latency, no fairness guarantees

- Latency proxy
  - Shortest-first selection; very small batches and timeouts
  - Lower tail latency at the cost of batching efficiency/throughput

See `PROXY_COMPARISON.md` for a fuller trade-off discussion and `CORRECTNESS_VALIDATION.md` for production correctness/observability strategy.

## Notes & Limitations

- The classification server returns random labels; this project focuses on proxy behavior, not model accuracy.
- The server processes exactly one request at a time; proxies use retries/backoff on 429.
- Tuning constants (`MAX_BATCH_SIZE`, `T_COALESCE_MS`, `T_MAX_WAIT_MS`, etc.) are inline at the top of each proxy module.
- Metrics are in-memory and reset on process restart.
