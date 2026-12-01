# fanout

**A measurement study of live-update delivery.** One trivial event stream, served five ways —
short polling, adaptive polling, long polling, Server-Sent Events, WebSocket — and measured
head-to-head: end-to-end latency (p50/p95/p99), bytes per client, server CPU/memory, and
missed-update rate, from 50 to 10,000 concurrent clients.

The write-up is [`docs/index.html`](docs/index.html) — *The Price of Freshness* — built from the
versioned runs in `data/`.

**How this was built.** I designed and directed this study. The code, experiments and analysis were developed with Claude (Anthropic) as an AI pair programmer, and the claim-verification and review passes described in §05 were AI-assisted as well. Every claim was re-derived from the raw run data in `data/`, and I have reviewed the results and take responsibility for them.

The application is deliberately trivial. The contribution is the rigor of the comparison and the
resulting **decision rule**: *for a given freshness target and client count, which transport wins,
and where are the crossover points?*

## Architecture

```
producer.js ──publish──▶ Redis pub/sub ──subscribe──▶ server.js ──▶ ring buffer (seq-indexed)
                                                          │
              ┌────────────┬──────────────┬───────────────┼────────────┬───────────┐
           /poll     /poll-debounced   /longpoll         /sse         /ws       /metrics
        (baseline)   (server-driven    (held request,  (persistent  (persistent  (JSON for
                      backoff hint)     wake-on-event)  HTTP stream)  duplex)     the harness)
```

- Every event carries a monotonic `seq` and a high-resolution `t_emit` timestamp.
  **Latency** = `t_recv − t_emit` per event; **loss** = gaps in `seq` — computed identically for
  all five transports, which is what makes the comparison apples-to-apples.
- The producer is a **separate process** (its CPU never pollutes the server measurement) and
  publishes through Redis, so K server instances can fan out the same stream horizontally.
- A per-instance ring buffer serves poll/long-poll reads and reconnect resync
  (`?since=<lastSeq>`, or SSE's native `Last-Event-ID`), and makes buffer-overrun loss explicit.

## Load harness

`harness/run.js` runs one scenario: fresh server + fresh producer + N clients spread across
parallel worker processes (~one per core), with a connect ramp, a warmup phase excluded from
stats, then a recorded measurement window. Results land in `results/<runId>.json`.

```bash
npm run bench -- --transport=ws --clients=2000 --rate=20 --duration=20
npm run sweep -- --tier=core  --reps=5   # headline cells: 5 transports x {50,500,2000} @20ev/s
npm run sweep -- --tier=rate  --reps=3   # arrival-rate axis: c=500 x {1,20,100} ev/s
npm run sweep -- --tier=scale --reps=3   # C10K frontier: {5000,10000} clients
npm run aggregate                        # median + spread per cell, with trust gating
```

**Replicates are interleaved, not blocked.** `--reps=5` runs every cell once, then every cell
again, rotating the order each round — rather than five back-to-back runs of one cell. Blocked
replicates confound a cell with whatever the machine was doing during its block; interleaving
spreads that noise across all cells so between-transport differences survive it.

`aggregate.js` reports the **median** across replicates (one contaminated run shifts a mean and
barely moves a median — the exact failure mode that invalidated an earlier sweep) together with
each cell's p99 min/max/spread. A cell is stamped `stable` only at n≥3 **and** spread ≤2×;
everything else is named in a trust summary so it cannot quietly become a claim.

## Flaky-network axis

macOS has no `tc`/`netem`, so impairment runs put **only the server** in a Linux container —
producer, clients, and Redis stay on the host so every timestamp comes from one clock.

```bash
docker compose -f docker/compose.yml up -d --build
./docker/netem.sh wifi        # clean | wifi | mobile | lossy | satellite | flapping
npm run netem -- --transport=ws --clients=500 --profile=wifi
./docker/netem.sh clear
```

Shaping is egress-only (server→client), so a polling transport's request leg stays fast: any
polling disadvantage measured here is a **lower** bound. Packet reordering is deliberately off —
TCP treats it as loss and it would confound the loss axis.

Two known defects of this rig, found after the matrix was run (the data in `data/` was produced
with them, so `docker/netem.sh` is left unchanged to match it):

- **The loss profiles apply almost no loss.** `wifi`, `mobile` and `lossy` request loss through
  netem's deprecated correlation argument (`loss P% C%`), whose generator in practice drops
  almost nothing (simulated 1e-7–2e-6 instead of 0.5–3%). Treat them as delay + jitter profiles;
  `satellite`'s uncorrelated 0.1% is the only loss actually applied. A fix would use plain `loss`
  or `loss gemodel`.
- **The default 1,000-packet queue throttles push.** No profile sets `limit`, and at 300 ms delay
  the push streams keep ~2,400 packets in flight while the polling transports stay under 1,000, so
  push latencies under `satellite` sit 70–100 ms above the delay model. A fix would add e.g.
  `limit 10000`.

Measurement-integrity details that matter:

- **Clock** — high-resolution monotonic time, calibrated per process against the shared system
  clock (median of 301 `Date.now()` samples), because raw `performance.timeOrigin` carries
  ~0.3–1.5ms of per-process error. Because `Date.now()` ticks in whole milliseconds, each
  process keeps up to ±0.5ms of residual, so a producer–client pair can disagree by up to ±1ms —
  the instrument's resolution floor; differences below ~1ms are not claims. Latencies that still
  measure negative are clamped to 0 and
  **counted** (`clampedSubResolution`), never silently dropped: silent dropping once censored
  31.8% of an SSE run's samples — all of them the fastest ones.
- **Generator saturation is detected, not ignored** — each load worker records its own event-loop
  delay; a run where the *generator* stalled is flagged `generatorLimited` rather than silently
  reported as server latency.
- **Byte accounting: one semantics** — the published bytes-per-client figure is socket-level wire
  bytes for every transport (HTTP responses incl. headers; SSE/WS via a `socket.bytesWritten`
  gauge incl. framing and heartbeats). App-level counters are kept alongside as a cross-check —
  the two meters agree to ~1% and imply an identical ~270B header cost per HTTP response.
- **Event-loop delay is reported as slices** — the delay histogram resets per 2s scrape, so the
  headline is labeled `sliceMax` (worst 2s slice, upward-biased by design) with the median slice
  published alongside; a single burst can't masquerade as typical behavior.
- **Orphan-proof runs** — every scenario gets a bind-probed free port, and the orchestrator asserts
  the responding server's `instanceId` matches the run it just launched — added after a leftover
  server from a killed sweep silently served (and corrupted) a later cell's measurements.
- **Serialize-once fan-out** — the server parses each Redis message once and reuses the original
  JSON string for every SSE/WS client, so results reflect transport overhead, not `JSON.stringify`.
- **Calibration** — fixed polling has a known answer: with a 0.9–1.1 s jittered interval the
  sampling-delay model gives p50 = 500 ms, p99 ≈ 1,037 ms and a mean of 501.7 ms. All 27 replicates
  from 50 to 5,000 clients put p50–p99 in exactly those histogram buckets, and at 20 and 100 events/s
  the exact mean came out 0.4–4 ms above the model — bounding any common timestamp bias to a few
  milliseconds. (At 1 event/s a run sees only 30 events, so its mean is too noisy to use.)

## Known limits (stated up front)

- **Loopback ≠ WAN.** The unimpaired sweeps have no real RTT or loss, so they measure per-instance
  efficiency and *relative* transport behavior — not internet-scale absolute throughput. The netem
  axis above supplies impairment, with the caveat that a container's virtual NIC adds its own
  ~0.1–0.5ms and that shaping is egress-only.
- **One host, one server process.** Redis fan-out means K instances *could* run, but every number
  here is single-instance. Horizontal scaling is a design property demonstrated, not a measurement.
- **Single-host clock.** Cross-process latency relies on a shared system clock; multi-host runs
  would need explicit clock-offset estimation.
- **Shared, mixed-core host.** Server, producer, Redis and six load-generator processes share one
  fanless M1 laptop (4 performance + 4 efficiency cores). The same cell, run in two back-to-back
  sessions with unchanged code, differed 1.1–1.6× in server CPU — so compare CPU only between
  transports run in the same session, never across sessions.
- **Socket model.** Simulated polling clients share one keep-alive socket pool per load-generator
  process; each SSE/WS client holds its own connection. That favours polling's server cost and
  means the 10,000-client tier compares connection counts as much as transports — it is reported
  descriptively, not ranked.
- **Run order.** Within each round the transport order is fixed (SSE always runs just before WS),
  so small differences between adjacent transports are confounded with run order.
- Requires Node ≥ 18 and a local Redis (`redis-cli ping` → `PONG`). Everything runs locally at $0.

## Quick start

```bash
npm install
npm run smoke   # spawns server + producer, probes all 5 transports, prints a latency table (~10 s)
npm run dev     # leaves server + producer running for manual poking
```

## Status

- [x] M1 - server: 5 transports, producer, Redis fan-out, metrics (verified end-to-end)
- [x] M2 - load harness: parallel workers, warmup/measure phases, per-run JSON + sweep CSV
- [x] M3a - replicated sweeps (interleaved reps, median + spread, trust gating)
- [x] M3b - flaky-network rig: containerized server + netem delay/jitter profiles (see the two
  rig defects above)
- [x] M3c - impairment matrix run: 5 profiles × 5 transports × 2 reps — indicative only (n=2)
- [x] M4 - write-up: [`docs/index.html`](docs/index.html); figures regenerate from `data/` via
  `python3 analysis/make_figures.py`, per-run CSVs via `python3 analysis/export_detail.py`
