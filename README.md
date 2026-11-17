# Advanced OS Project — Microservices Performance Analysis (In Progress...)

A course project for analyzing and optimizing the microservices benchmark. The repository currently contains the **ETL / data-cleansing pipeline (Step 1)**, with subsequent analysis and optimization steps planned as future work.

---

## 📌 Project Goal

Build an end-to-end pipeline which does these steps:

1. **ETL & Cleansing** — clean and reshape the raw, wide-format monitoring CSVs into analysis-ready tables (✅ done).
2. **Analytical Jupyter Notebooks** — study per-service CPU / memory / network / latency behavior over time (planned).
3. **Local Optimization Experiment** — implement a small optimization (e.g. placement / scheduling / scaling) on a Linux-local subset of services (planned).
4. **Evaluation & Visualization** — compare before vs. after optimization using charts and tables (planned).

---

## 🗺 Roadmap

| # | Stage | Status |
|---|---|---|
| 1 | ETL & Cleansing (PySpark) | ✅ Completed |
| 2 | Analytical Jupyter Notebooks | ⏳ Planned |
| 3 | Local Optimization Experiment | ⏳ Planned |
| 4 | Evaluation & Visualization | ⏳ Planned |

---

## 🔄 Step 1 — ETL Pipeline (Completed)

A PySpark job that reads the three raw CSVs, normalizes them, and writes **one CSV per metric** (long format, analysis-friendly).

---

## 🔮 Planned Work

### Step 2 — Analytical Jupyter Notebooks
- Per-service time-series of CPU rate, memory, network throughput, and latency.
- Identify hot services, saturated VMs, and latency outliers.
- Correlate resource usage spikes with RPC path latency.

### Step 3 — Local Optimization Experiment
- Deploy a small subset of services locally (Docker / Linux).
- Apply an optimization strategy: e.g. co-locating chatty services, adjusting thread pools / connection pools, or horizontal scaling.
- Collect before/after telemetry under a controlled workload.

### Step 4 — Evaluation & Visualization
- Side-by-side comparison charts (before vs. after) for latency percentiles, CPU usage, and throughput.
- Summary tables quantifying the improvement.

