"""Regenerate every figure in the paper from the versioned data in data/.

Each figure is rendered four times: light and dark (the paper follows the reader's color
scheme), each in a wide layout for laptops and a narrow one for phones. The wide charts
scale down to ~5 px text on a phone, so the narrow layout uses larger text and a legend
below the plot instead of labels at the line ends. Medians are recomputed here from the per-run file
rather than read from the pre-aggregated cells CSV, so a figure can never silently
disagree with the raw runs.

    python3 analysis/make_figures.py [--out DIR]
"""
import argparse
import csv
import os
import statistics
from collections import defaultdict

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.ticker import FixedLocator, NullLocator  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ORDER = ["poll", "poll-debounced", "longpoll", "sse", "ws"]
NAMES = {"poll": "fixed poll (1 s)", "poll-debounced": "adaptive poll", "longpoll": "long poll",
         "sse": "SSE", "ws": "WebSocket"}

# Categorical palette, CVD-validated as a set for each surface (adjacent-pair deltaE >= 8.4).
# Three light-mode hues sit below 3:1 on the light surface, so every series is also direct-labeled.
THEMES = {
    "light": dict(bg="#fcfcfb", ink="#14202b", ink2="#54626f", grid="#dbe2e8", base="#8494a1",
                  series={"poll": "#2a78d6", "poll-debounced": "#eb6834", "longpoll": "#1baf7a",
                          "sse": "#eda100", "ws": "#e87ba4"}),
    "dark": dict(bg="#1a1a19", ink="#e8eef1", ink2="#9aa9b2", grid="#2c2c2a", base="#6b7b85",
                 series={"poll": "#3987e5", "poll-debounced": "#d95926", "longpoll": "#199e70",
                         "sse": "#c98500", "ws": "#d55181"}),
}
SANS = "Helvetica Neue"
MONO = "Menlo"

# Wide: ~900 px on a laptop. Narrow: ~330 px on a phone, rendered at 4.2 in so 10.5 pt text
# lands near 11 px on screen.
LAYOUTS = {
    "wide": dict(mobile=False, w=9.0, tick=9, axis=10, label=9.5, note=9),
    "narrow": dict(mobile=True, w=4.2, tick=10.5, axis=11, label=11, note=10),
}


def load_runs():
    with open(os.path.join(ROOT, "data", "campaign-2026-08-27-runs-detail.csv")) as f:
        return list(csv.DictReader(f))


def load_netem():
    with open(os.path.join(ROOT, "data", "netem-matrix-2026-08-27-detail.csv")) as f:
        return list(csv.DictReader(f))


def cells(runs, duration=None):
    """(transport, clients, rate) -> dict of medians and p99 range across replicates.

    `duration` restricts to one measurement session. The campaign ran in sessions whose
    absolute server CPU differed by up to 1.6x for identical code and settings (same cell,
    two back-to-back sessions), so a figure must never mix sessions: core-tier runs are the
    20 s windows, rate-tier runs the 30 s windows.
    """
    g = defaultdict(list)
    for r in runs:
        if duration is not None and int(r["durationSec"]) != duration:
            continue
        g[(r["transport"], int(r["clients"]), float(r["rate"]))].append(r)
    out = {}
    for k, rs in g.items():
        p99 = [float(r["p99ms"]) for r in rs]
        out[k] = dict(
            n=len(rs), p99=statistics.median(p99), p99min=min(p99), p99max=max(p99),
            p50=statistics.median(float(r["p50ms"]) for r in rs),
            cpu=statistics.median(float(r["serverCpuPct"]) for r in rs),
            cpumin=min(float(r["serverCpuPct"]) for r in rs),
            cpumax=max(float(r["serverCpuPct"]) for r in rs),
            kb=statistics.median(float(r["wireBytesPerClient"]) for r in rs) / 1024,
            # bytes are window totals, so normalize before comparing windows of different length
            bpe=statistics.median(float(r["wireBytesPerClient"]) / (float(r["rate"]) * float(r["wallSec"]))
                                  for r in rs),
        )
    return out


def style(ax, t, L):
    ax.set_facecolor(t["bg"])
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    for s in ("left", "bottom"):
        ax.spines[s].set_color(t["base"])
        ax.spines[s].set_linewidth(0.8)
    ax.tick_params(colors=t["ink2"], labelsize=L["tick"], length=0, pad=6)
    for lab in ax.get_xticklabels() + ax.get_yticklabels():
        lab.set_fontfamily(MONO)
    ax.grid(True, axis="y", color=t["grid"], linewidth=0.8)
    ax.set_axisbelow(True)


def axis_label(ax, t, L, x=None, y=None):
    if x:
        ax.set_xlabel(x, fontfamily=SANS, fontsize=L["axis"], color=t["ink2"], labelpad=8)
    if y:
        ax.set_ylabel(y, fontfamily=SANS, fontsize=L["axis"], color=t["ink2"], labelpad=8)


def finish_lines(fig, ax, t, L, ends, x_end, x_label, wide_adjust):
    """Lay out a line chart: direct end labels when wide, a legend below the plot when narrow."""
    if not L["mobile"]:
        fig.subplots_adjust(**{k: v for k, v in wide_adjust.items() if not k.startswith("m_")})
        end_labels(ax, t, ends, x_end, x_label)
        return
    from matplotlib.lines import Line2D
    handles = [Line2D([0], [0], color=t["series"][k], lw=2, marker="o", markersize=5,
                      markeredgecolor=t["bg"]) for k in ORDER]
    fig.legend(handles, [NAMES[k] for k in ORDER], loc="lower center", ncol=2, frameon=False,
               prop={"family": SANS, "size": L["label"]}, labelcolor=t["ink"],
               handlelength=1.6, columnspacing=1.2, bbox_to_anchor=(0.5, 0.005))
    fig.subplots_adjust(left=wide_adjust.get("m_left", 0.2), right=0.95, top=0.97,
                        bottom=wide_adjust.get("m_bottom", 0.34))


def end_labels(ax, t, items, x_end, x_label, gap_pt=13):
    """Direct-label line ends, spaced in SCREEN points so converging lines stay readable.

    Spacing has to be computed on screen, not in data units: on a log axis the same data gap
    is a different number of pixels depending on where it sits. Call only after limits, scale
    and subplots_adjust are final, since all three change the data->screen transform. A label
    pushed off its line gets a thin leader back to the line's end, so it can't be misread.
    """
    fig = ax.figure
    trans, inv = ax.transData, ax.transData.inverted()
    gap = gap_pt * fig.dpi / 72
    pts = sorted(items, key=lambda it: it[1])
    want = [trans.transform((x_end, v))[1] for _, v in pts]
    got = list(want)
    for i in range(1, len(got)):
        if got[i] - got[i - 1] < gap:
            got[i] = got[i - 1] + gap
    # centre the stack on the lines it labels rather than letting it drift upward
    shift = (sum(want) - sum(got)) / len(got)
    lo = trans.transform((x_end, ax.get_ylim()[0]))[1]
    shift = max(shift, lo - got[0])
    got = [g + shift for g in got]
    xl_disp = trans.transform((x_label, 0))[0]
    for (key, v), w, g in zip(pts, want, got):
        y_lab = inv.transform((xl_disp, g))[1]
        if abs(g - w) > 2:
            ax.plot([x_end, x_label], [v, y_lab], color=t["series"][key], lw=0.8, alpha=0.6,
                    clip_on=False, zorder=2)
        ax.text(x_label, y_lab, " " + NAMES[key], va="center", ha="left", fontsize=9.5,
                fontfamily=SANS, fontweight="medium", color=t["ink"], clip_on=False)


def ms_ticks(ax, vals):
    ax.yaxis.set_major_locator(FixedLocator(vals))
    ax.yaxis.set_minor_locator(NullLocator())
    ax.set_yticklabels([("%g s" % (v / 1000)) if v >= 1000 else ("%g ms" % v) for v in vals])


def fig_latency_scale(c, t, L, clients):
    fig, ax = plt.subplots(figsize=(L["w"], 4.5 if not L["mobile"] else 4.8))
    fig.patch.set_facecolor(t["bg"])
    xs = list(range(len(clients)))
    ends = []
    for k in ORDER:
        col = t["series"][k]
        pts = [(i, c[(k, n, 20.0)]) for i, n in enumerate(clients) if (k, n, 20.0) in c]
        if not pts:
            continue
        for i, d in pts:  # replicate range first, so the median line sits on top
            if d["p99max"] / d["p99min"] > 1.02:
                ax.plot([i, i], [d["p99min"], d["p99max"]], color=col, lw=6, alpha=0.22,
                        solid_capstyle="round", zorder=2)
        ax.plot([p[0] for p in pts], [p[1]["p99"] for p in pts], color=col, lw=2, zorder=3)
        ax.scatter([p[0] for p in pts], [p[1]["p99"] for p in pts], s=34, color=col,
                   edgecolor=t["bg"], linewidth=1.5, zorder=4)
        ends.append((k, pts[-1][1]["p99"]))
    ax.set_yscale("log")
    ax.set_ylim(2.5, 2600)
    ms_ticks(ax, [3, 10, 30, 100, 300, 1000])
    ax.set_xticks(xs)
    ax.set_xticklabels([f"{n:,}" for n in clients])
    ax.set_xlim(-0.25, len(clients) - 1 + 0.25)
    style(ax, t, L)
    axis_label(ax, t, L, x="concurrent clients (20 events/s)", y="p99 delivery latency")
    finish_lines(fig, ax, t, L, ends, len(clients) - 1, len(clients) - 1 + 0.25,
                 dict(left=0.1, right=0.8, top=0.95, bottom=0.15, m_left=0.21))
    return fig


def fig_cpu_rate(c, t, L):
    rates = [1.0, 20.0, 100.0]
    fig, ax = plt.subplots(figsize=(L["w"], 4.4 if not L["mobile"] else 4.8))
    fig.patch.set_facecolor(t["bg"])
    ends = []
    for k in ORDER:
        ys = [c[(k, 500, r)]["cpu"] for r in rates]
        col = t["series"][k]
        for r in rates:  # replicate range behind each median, as in the latency figure
            d = c[(k, 500, r)]
            if d["cpumax"] - d["cpumin"] > 1.0:
                ax.plot([r, r], [d["cpumin"], d["cpumax"]], color=col, lw=6, alpha=0.22,
                        solid_capstyle="round", zorder=2)
        ax.plot(rates, ys, color=col, lw=2, zorder=3)
        ax.scatter(rates, ys, s=34, color=col, edgecolor=t["bg"], linewidth=1.5, zorder=4)
        ends.append((k, ys[-1]))
    ax.axhline(100, color=t["base"], lw=0.9, ls=(0, (4, 4)), zorder=1)
    ax.text(0.9, 101.5, "one core", fontsize=L["note"], fontfamily=SANS, color=t["ink2"], va="bottom")
    # Rate spans two decades; a log axis keeps segment slopes honest. Only three rates were
    # measured, so where two lines cross between them is interpolation, not measurement.
    ax.set_xscale("log")
    ax.xaxis.set_major_locator(FixedLocator(rates))
    ax.xaxis.set_minor_locator(NullLocator())
    ax.set_xticklabels(["1", "20", "100"])
    ax.set_xlim(0.8, 125)
    ax.set_ylim(0, 108)
    ax.yaxis.set_major_locator(FixedLocator([0, 25, 50, 75, 100]))
    ax.set_yticklabels(["0%", "25%", "50%", "75%", "100%"])
    style(ax, t, L)
    axis_label(ax, t, L, x="events/s, log scale (500 clients)" if L["mobile"] else
               "events per second, log scale (500 clients)", y="server CPU")
    finish_lines(fig, ax, t, L, ends, 100, 125,
                 dict(left=0.1, right=0.8, top=0.95, bottom=0.15, m_left=0.2))
    return fig


def fig_frontier(c, t, L):
    fig, ax = plt.subplots(figsize=(L["w"], 4.5 if not L["mobile"] else 4.4))
    fig.patch.set_facecolor(t["bg"])
    offs = {"poll": (8, 0), "poll-debounced": (8, 0), "longpoll": (-8, 0), "sse": (8, 7), "ws": (8, -7)}
    if L["mobile"]:  # narrow: keep labels clear of each other and of the plot edges
        offs = {"poll": (8, 0), "poll-debounced": (-9, 0), "longpoll": (0, 12), "sse": (8, 8), "ws": (8, -8)}
    for k in ORDER:
        d = c[(k, 2000, 20.0)]
        ax.scatter(d["cpu"], d["p99"], s=90, color=t["series"][k], edgecolor=t["bg"], linewidth=2, zorder=4)
        dx, dy = offs[k]
        ha = "right" if dx < 0 else ("center" if dx == 0 else "left")
        ax.annotate(NAMES[k], (d["cpu"], d["p99"]), xytext=(dx, dy), textcoords="offset points",
                    ha=ha, va="center", fontsize=L["label"], fontfamily=SANS,
                    fontweight="medium", color=t["ink"])
    ax.set_yscale("log")
    ax.set_ylim(8, 2000)
    ms_ticks(ax, [10, 30, 100, 300, 1000])
    ax.set_xlim(0, 140)
    ax.xaxis.set_major_locator(FixedLocator([0, 25, 50, 75, 100, 125]))
    if L["mobile"]:
        ax.xaxis.set_major_locator(FixedLocator([0, 50, 100]))
        ax.set_xticklabels(["0%", "50%", "100%"])
    else:
        ax.set_xticklabels(["0%", "25%", "50%", "75%", "100%", "125%"])
    ax.axvline(100, color=t["base"], lw=0.9, ls=(0, (4, 4)), zorder=1)
    ax.text(101.5, 1500, "one core", fontsize=L["note"], fontfamily=SANS, color=t["ink2"], va="center")
    ax.text(3, 10.5, "lower-left: fresher, cheaper" if L["mobile"] else "lower-left is fresher and cheaper",
            fontsize=L["note"], fontfamily=SANS, color=t["ink2"])
    style(ax, t, L)
    ax.grid(True, axis="x", color=t["grid"], linewidth=0.8)
    axis_label(ax, t, L, x="server CPU (2,000 clients, 20 ev/s)" if L["mobile"] else
               "server CPU (2,000 clients, 20 events/s)", y="p99 delivery latency")
    if L["mobile"]:
        fig.subplots_adjust(left=0.21, right=0.95, top=0.95, bottom=0.17)
    else:
        fig.subplots_adjust(left=0.1, right=0.97, top=0.95, bottom=0.15)
    return fig


def fig_netem(nrows, t, L):
    prof = ["clean", "wifi", "lossy", "mobile", "satellite"]
    # Label each profile by the delay that was actually applied. The wifi, lossy and mobile
    # profiles also REQUESTED loss, but through netem's deprecated correlation option, which in
    # practice drops almost nothing -- so the axis must not advertise a loss that did not happen.
    sub = ["", "20 ± 5 ms", "30 ± 10 ms", "60 ± 20 ms", "300 ± 20 ms"]
    g = defaultdict(list)
    for r in nrows:
        g[(r["profile"], r["transport"])].append(float(r["p50ms"]))
    if L["mobile"]:  # narrow: the ± jitter is in the caption; delay alone fits under each name
        sub = ["", "20 ms", "30 ms", "60 ms", "300 ms"]
    fig, ax = plt.subplots(figsize=(L["w"], 4.5 if not L["mobile"] else 4.8))
    fig.patch.set_facecolor(t["bg"])
    ends = []
    for k in ORDER:
        ys = [statistics.median(g[(p, k)]) for p in prof]
        col = t["series"][k]
        ax.plot(range(5), ys, color=col, lw=2, zorder=3)
        ax.scatter(range(5), ys, s=34, color=col, edgecolor=t["bg"], linewidth=1.5, zorder=4)
        ends.append((k, ys[-1]))
    ax.set_yscale("log")
    ax.set_ylim(5, 1500)
    ms_ticks(ax, [10, 30, 100, 300, 1000])
    ax.set_xticks(range(5))
    ax.set_xticklabels([f"{p}\n{s}" for p, s in zip(prof, sub)])
    for lab in ax.get_xticklabels():
        lab.set_fontfamily(SANS)
    ax.set_xlim(-0.2, 4.2) if not L["mobile"] else ax.set_xlim(-0.35, 4.35)
    style(ax, t, L)
    for lab in ax.get_xticklabels():
        lab.set_fontfamily(SANS)
        if L["mobile"]:
            lab.set_fontsize(L["tick"] - 0.5)
    axis_label(ax, t, L, y="p50 delivery latency")
    finish_lines(fig, ax, t, L, ends, 4, 4.2,
                 dict(left=0.1, right=0.8, top=0.95, bottom=0.18, m_left=0.21, m_bottom=0.29))
    return fig


def fig_bandwidth(c, t, L):
    rates = [1.0, 20.0, 100.0]
    fig, ax = plt.subplots(figsize=(L["w"], 4.4 if not L["mobile"] else 4.8))
    fig.patch.set_facecolor(t["bg"])
    ends = []
    for k in ORDER:
        ys = [c[(k, 500, r)]["bpe"] for r in rates]
        col = t["series"][k]
        ax.plot(rates, ys, color=col, lw=2, zorder=3)
        ax.scatter(rates, ys, s=34, color=col, edgecolor=t["bg"], linewidth=1.5, zorder=4)
        ends.append((k, ys[-1]))
    ax.set_yscale("log")
    ax.set_ylim(170, 2600)
    ax.yaxis.set_major_locator(FixedLocator([200, 300, 500, 1000, 2000]))
    ax.yaxis.set_minor_locator(NullLocator())
    ax.set_yticklabels(["200 B", "300 B", "500 B", "1 KB", "2 KB"])
    ax.set_xscale("log")
    ax.xaxis.set_major_locator(FixedLocator(rates))
    ax.xaxis.set_minor_locator(NullLocator())
    ax.set_xticklabels(["1", "20", "100"])
    ax.set_xlim(0.8, 125)
    style(ax, t, L)
    axis_label(ax, t, L, x="events/s, log scale (500 clients)" if L["mobile"] else
               "events per second, log scale (500 clients)",
               y="bytes per event" if L["mobile"] else "server-to-client bytes per event")
    finish_lines(fig, ax, t, L, ends, 100, 125,
                 dict(left=0.11, right=0.8, top=0.95, bottom=0.15, m_left=0.22))
    return fig


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=os.path.join(ROOT, "analysis", "figures"))
    ap.add_argument("--clients", default="50,500,2000", help="client counts for the latency figure")
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    runs = load_runs()
    core = cells(runs, duration=20)   # core session: 50 / 500 / 2,000 clients at 20 ev/s
    rate = cells(runs, duration=30)   # rate session: 500 clients at 1 / 20 / 100 ev/s
    n = load_netem()
    clients = [int(x) for x in a.clients.split(",")]
    figs = {
        "latency-scale": lambda t, L: fig_latency_scale(core, t, L, clients),
        "cpu-rate": lambda t, L: fig_cpu_rate(rate, t, L),
        "frontier": lambda t, L: fig_frontier(core, t, L),
        "netem": lambda t, L: fig_netem(n, t, L),
        "bandwidth": lambda t, L: fig_bandwidth(rate, t, L),
    }
    for name, make in figs.items():
        for lname, L in LAYOUTS.items():
            for theme, t in THEMES.items():
                fig = make(t, L)
                suffix = "" if lname == "wide" else "-m"
                p = os.path.join(a.out, f"{name}-{theme}{suffix}.png")
                fig.savefig(p, dpi=200, facecolor=t["bg"])
                plt.close(fig)
                print(f"{os.path.basename(p)}  {os.path.getsize(p) // 1024} KB")


if __name__ == "__main__":
    main()
