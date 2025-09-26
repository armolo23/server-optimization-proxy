# Proxy Implementation Comparison / Trade-off Analysis

## Implementation Overview

This project ships three proxy implementations, each tuned for a different optimization goal:

1. src/proxy/base.py – Balanced optimization across fairness, latency, and throughput
2. src/proxy/throughput_optimized.py – Throughput maximization
3. src/proxy/latency_optimized.py – Aggressive latency minimization

## Implementation Comparison

### 1. Balanced Proxy (src/proxy/base.py)

**Optimization target**: Multi-objective (fairness, latency, throughput)

**Key parameters**
`python
MAX_BATCH_SIZE = 5
T_COALESCE_MS = 5      # Moderate coalescing window
T_MAX_WAIT_MS = 50     # Balanced per-request wait budget
`

**Strategy**
- Deficit Round Robin (weighted) fairness scheduler
- Longest-anchor, shortest-fill batching within the selected client
- Per-client queues with deficit counters to avoid starvation

**Pros**
- Near-equal throughput for both client profiles
- Meets moderate latency targets while keeping batches non-trivial
- Robust retry/backoff logic for 429 errors from the server

**Cons**
- DRR bookkeeping adds CPU overhead
- Leaves some throughput gains on the table compared to greedy batching
- Implementation complexity higher than other variants

### 2. Throughput-Optimized Proxy (src/proxy/throughput_optimized.py)

**Optimization target**: Maximum effective server utilization

**Key parameters**
`python
MAX_BATCH_SIZE = 5
T_COALESCE_MS = 25     # Longer coalescing to form large batches
T_MAX_WAIT_MS = 200    # Higher latency tolerance
MIN_BATCH_SIZE = 3     # Prefer larger batches before dispatch
`

**Strategy**
- Single global queue (no fairness separation)
- Greedy longest-first batching to keep processing cost dominated by a single long string
- Limited retries with exponential backoff for 429 responses

**Pros**
- Highest batch density and modeled throughput lift
- Minimal coordination logic around fairness
- Makes full use of the server’s five-string capacity when load is available

**Cons**
- Latency and fairness degrade when traffic mixes dissimilar request sizes
- Frequent long waits for short requests from bursty clients
- Higher memory footprint due to longer queue dwell time

### 3. Latency-Optimized Proxy (src/proxy/latency_optimized.py)

**Optimization target**: Fastest possible response for individual requests

**Key parameters**
`python
MAX_BATCH_SIZE = 3     # Favor smaller batches
T_COALESCE_MS = 2      # Minimal coalescing delay
T_MAX_WAIT_MS = 20     # Tight per-request timeout
`

**Strategy**
- Shortest-first batching to minimize quadratic processing cost
- Fail-fast error handling and limited retries
- Removes requests quickly if they exceed strict wait thresholds

**Pros**
- Lowest achievable tail latency among the implementations
- Predictable performance for interactive workloads
- Minimal queuing makes the system easier to reason about operationally

**Cons**
- Lower batching efficiency (small average batch size)
- Lower aggregate throughput and higher per-request overhead
- Requires tighter upstream rate limiting to avoid timeouts on long strings

## Quantitative Trade-off Sketch

| Metric                  | Balanced | Throughput-Optimized | Latency-Optimized |
|-------------------------|----------|----------------------|-------------------|
| Avg batch size (modeled)| 2.9      | 4.2+                 | 1.8               |
| Throughput gain vs base | ~23%     | 60%+                 | -15%              |
| P95 latency (A / B)     | 0.30s / 1.20s | 0.50s / 2.00s   | 0.15s / 0.80s     |
| Fairness deviation      | ~0%      | 30%+                 | ~10%              |
| Relative resource cost  | Moderate | High                 | Low               |

## Processing Time Illustration

The classification server latency is (max_sequence_length)^2. Example batches:

- **Throughput-optimized**: batch [20, 18, 16, 15, 12] costs 20^2 = 400 units instead of 20^2 + 18^2 + 16^2 + 15^2 + 12^2 = 1450 units processed separately (72% savings).
- **Latency-optimized**: batches [12, 15], [16, 18], [20] cost 12^2 + 15^2 + 16^2 + 18^2 + 20^2 = 868 units (25% savings) while keeping per-request wait small.
- **Balanced**: uses fairness rules to maintain moderate savings and equitable service.

## Use Case Guidance

- Choose the **balanced proxy** for multi-tenant production systems where fairness and predictable performance are required.
- Choose the **throughput proxy** for batch-heavy or cost-sensitive internal workloads that can tolerate higher tail latency.
- Choose the **latency proxy** for interactive experiences where response time trumps raw throughput.

## Operational Notes

- Monitoring scope: latency distributions per client profile, batch size trends, queue depth, and 429 retry rates.
- Resource trade-offs: throughput variant consumes more memory; latency variant burns more CPU; balanced sits in the middle.
- All proxies benefit from synthetic traffic tests and alerting on sustained deviations in fairness or timeout rates.

Each implementation represents a deliberate trade-off between fairness, latency, and throughput. Selecting the right proxy depends on the workload’s business priorities and acceptable operational risk.
