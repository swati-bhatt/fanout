"""Flatten the per-run JSON results into versioned CSVs under data/.

The per-run JSONs in results/ are gitignored, but several fields that matter to the
paper's conclusions live only there -- most importantly client connect failures,
request errors, and the server's live connection count at the end of a run. Without
them, the >=5000-client results cannot be interpreted: a delivery ratio below 1 with
zero sequence gaps can mean lateness OR clients that never connected, and only these
fields tell the two apart.

    python3 analysis/export_detail.py
"""
import csv
import glob
import json
import os

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

FIELDS = [
    "runId", "transport", "clients", "rate", "rep", "durationSec", "warmupSec", "wallSec",
    "latSamples", "clampedSubResolution", "p50ms", "p95ms", "p99ms", "maxMs",
    "deliveryRatio", "missed", "connectFailures", "reconnects", "errors",
    "serverConnectionsAtEnd", "serverRequests", "serverEventsDelivered", "serverBackpressure",
    "wireBytesPerClient", "serverCpuPct", "serverRssMaxMB",
    "serverLoopP99SliceMaxMs", "serverLoopP99SliceMedMs",
    "generatorLoopP99ms", "generatorLimited", "meanMs", "minMs",
]


def row(r, rep):
    s, L, d, c = r["scenario"], r["latencyMs"], r["delivery"], r["client"]
    w, srv, g = r["serverWire"], r["server"], r["generator"]
    return {
        "runId": r["runId"], "transport": s["transport"], "clients": s["clients"], "rate": s["rate"],
        "rep": rep, "durationSec": s["durationSec"], "warmupSec": s.get("warmupSec", ""),
        "wallSec": r["wallSec"], "latSamples": L.get("count", 0),
        "clampedSubResolution": L.get("clampedSubResolution", 0),
        "p50ms": L.get("p50", ""), "p95ms": L.get("p95", ""), "p99ms": L.get("p99", ""), "maxMs": L.get("max", ""),
        "deliveryRatio": d.get("deliveryRatio", ""), "missed": d.get("missed", 0),
        "connectFailures": c.get("connectFailures", 0), "reconnects": c.get("reconnects", 0), "errors": c.get("errors", 0),
        "serverConnectionsAtEnd": w.get("connectionsAtEnd", ""), "serverRequests": w.get("requests", ""),
        "serverEventsDelivered": w.get("eventsDelivered", ""), "serverBackpressure": w.get("backpressure", 0),
        "wireBytesPerClient": w.get("bytesPerClient", ""), "serverCpuPct": srv.get("cpuPct", ""),
        "serverRssMaxMB": srv.get("rssMaxMB", ""),
        "serverLoopP99SliceMaxMs": srv.get("loopDelayP99SliceMaxMs", ""),
        "serverLoopP99SliceMedMs": srv.get("loopDelayP99SliceMedMs", ""),
        "generatorLoopP99ms": g.get("loopDelayP99Ms", ""), "generatorLimited": g.get("generatorLimited", ""),
        "meanMs": L.get("mean", ""), "minMs": L.get("min", ""),
    }


def main():
    # rep numbers live in the sweep CSV, keyed by runId
    reps = {}
    with open(os.path.join(ROOT, "data", "campaign-2026-08-27-runs.csv")) as f:
        for r in csv.DictReader(f):
            reps[r["runId"]] = r.get("rep", "")

    runs = []
    for p in glob.glob(os.path.join(ROOT, "results", "*.json")):
        r = json.load(open(p))
        if r["runId"] in reps:  # only runs that belong to the published campaign
            runs.append(row(r, reps[r["runId"]]))
    runs.sort(key=lambda x: (x["rate"], x["clients"], x["transport"], str(x["rep"])))
    out = os.path.join(ROOT, "data", "campaign-2026-08-27-runs-detail.csv")
    with open(out, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS)
        w.writeheader()
        w.writerows(runs)
    print(f"{len(runs)} campaign runs -> {os.path.relpath(out, ROOT)}  (of {len(reps)} in the sweep CSV)")

    nfields = ["runId", "profile", "transport", "clients", "rate", "wallSec", "latSamples",
               "p50ms", "p95ms", "p99ms", "maxMs", "deliveryRatio", "missed", "reconnects",
               "connectFailures", "errors", "wireBytesPerClient", "generatorLimited", "meanMs", "minMs"]
    nruns = []
    for p in glob.glob(os.path.join(ROOT, "results", "netem", "*.json")):
        r = json.load(open(p))
        s, L, d, res = r["scenario"], r["latencyMs"], r["delivery"], r["resilience"]
        nruns.append({
            "runId": r["runId"], "profile": r.get("netemProfile", s.get("profile", "")),
            "transport": s["transport"], "clients": s["clients"], "rate": s["rate"], "wallSec": r["wallSec"],
            "latSamples": L.get("count", 0), "p50ms": L.get("p50", ""), "p95ms": L.get("p95", ""),
            "p99ms": L.get("p99", ""), "maxMs": L.get("max", ""), "deliveryRatio": d.get("deliveryRatio", ""),
            "missed": res.get("missed", 0), "reconnects": res.get("reconnects", 0),
            "connectFailures": res.get("connectFailures", 0), "errors": res.get("errors", 0),
            "wireBytesPerClient": r["serverWire"].get("bytesPerClient", ""),
            "generatorLimited": r["generator"].get("generatorLimited", ""),
            "meanMs": L.get("mean", ""), "minMs": L.get("min", ""),
        })
    nruns.sort(key=lambda x: (x["profile"], x["transport"], x["runId"]))
    nout = os.path.join(ROOT, "data", "netem-matrix-2026-08-27-detail.csv")
    with open(nout, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=nfields)
        w.writeheader()
        w.writerows(nruns)
    print(f"{len(nruns)} impairment runs -> {os.path.relpath(nout, ROOT)}")


if __name__ == "__main__":
    main()
