"""Experiment: does adding consumers to a group reduce consumer lag?

Keep the producer running while this script:
  phase 1: starts 1 consumer   -> it owns all 3 partitions
  phase 2: adds a 2nd consumer -> Kafka rebalances, partitions are split 2/1
  phase 3: adds a 3rd consumer -> one partition each
Every consumer sleeps --delay seconds per message, so a single consumer cannot keep up
with Wikipedia's edit rate. Lag is sampled every 2 s from Kafka.

    python run_experiment.py --phase-seconds 120 --delay 0.05

Output (results/ folder): lag samples CSV, summary table (Markdown) and a lag chart PNG.
"""
import argparse
import csv
import subprocess
import sys
import time
from pathlib import Path

from common import ROOT, LagReader, connect_db, log

SAMPLE_EVERY = 2.0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--phase-seconds", type=int, default=120)
    ap.add_argument("--delay", type=float, default=0.05, help="processing time per message (s)")
    ap.add_argument("--max-consumers", type=int, default=3)
    ap.add_argument("--warmup", type=int, default=10,
                    help="seconds at the start of each phase ignored in the rates (rebalance settling)")
    a = ap.parse_args()

    group = f"exp-{time.strftime('%H%M%S')}"
    out = ROOT / "results"
    out.mkdir(exist_ok=True)
    db = connect_db()
    reader = LagReader(group)
    log("experiment", f"group={group} delay={a.delay}s/msg phases=1..{a.max_consumers} x {a.phase_seconds}s")

    procs, samples = [], []  # samples: (t, phase, partition, end, committed, lag)
    t_start = time.time()
    try:
        for n in range(1, a.max_consumers + 1):
            log("experiment", f"=== PHASE {n}: starting consumer exp-c{n} ({n} consumer(s) in group) ===")
            procs.append(subprocess.Popen(
                [sys.executable, "-u", str(ROOT / "consumer.py"), "--group", group,
                 "--name", f"exp-c{n}", "--delay", str(a.delay)], cwd=ROOT))
            phase_end = time.time() + a.phase_seconds
            while time.time() < phase_end:
                t = time.time()
                rows = reader.sample()
                for r in rows:
                    samples.append((t - t_start, n, r["partition"], r["end_offset"], r["committed"], r["lag"]))
                db.executemany("INSERT INTO lag VALUES (?,?,?,?,?,?)",
                               [(t, group, r["partition"], r["end_offset"], r["committed"], r["lag"]) for r in rows])
                db.commit()
                lag_now = sum(r["lag"] or 0 for r in rows)
                per = "  ".join(f"p{r['partition']}={r['lag'] if r['lag'] is not None else '-'}" for r in rows)
                log("experiment", f"phase {n}  total lag={lag_now:<6} {per}")
                time.sleep(max(0.0, SAMPLE_EVERY - (time.time() - t)))
    except KeyboardInterrupt:
        log("experiment", "interrupted, writing what we have")
    finally:
        for p in procs:
            p.terminate()
        reader.close()

    # ---- raw samples ----
    csv_path = out / f"{group}_samples.csv"
    with open(csv_path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["t_seconds", "consumers", "partition", "end_offset", "committed", "lag"])
        w.writerows(samples)

    # ---- per-phase summary ----
    by_time: dict[float, dict] = {}
    for t, n, p, end, com, lag in samples:
        s = by_time.setdefault(t, {"n": n, "end": 0, "com": 0, "lag": 0, "ok": True, "plag": {}})
        s["end"] += end
        s["lag"] += lag or 0
        s["plag"][p] = lag
        if com is None:
            s["ok"] = False
        else:
            s["com"] += com
    ts = sorted(by_time)

    lines = [f"# Consumer scaling experiment `{group}`", "",
             f"- processing delay per message: {a.delay * 1000:.0f} ms "
             f"(max ~{1 / a.delay:.0f} msg/s per consumer)" if a.delay else "- no processing delay",
             f"- phase length: {a.phase_seconds} s (first {a.warmup} s of each phase excluded from rates)", "",
             "| Consumers | Produce rate (msg/s) | Consume rate (msg/s) | Lag at phase end | Lag growth (msg/s) | Lag at end per partition |",
             "|---|---|---|---|---|---|"]
    for n in range(1, a.max_consumers + 1):
        pts = [t for t in ts if by_time[t]["n"] == n]
        if not pts:
            continue
        steady = [t for t in pts if t - pts[0] >= a.warmup and by_time[t]["ok"]] or pts
        t0, t1 = steady[0], steady[-1]
        dt = (t1 - t0) or 1
        s0, s1 = by_time[t0], by_time[t1]
        prod = (s1["end"] - s0["end"]) / dt
        cons = (s1["com"] - s0["com"]) / dt
        growth = (s1["lag"] - s0["lag"]) / dt
        plag = ", ".join(f"p{p}={v}" for p, v in sorted(by_time[pts[-1]]["plag"].items()))
        lines.append(f"| {n} | {prod:.1f} | {cons:.1f} | {by_time[pts[-1]]['lag']} | {growth:+.1f} | {plag} |")
    lines += ["", "Lag growth > 0: the group is falling behind. < 0: it is catching up."]
    summary = "\n".join(lines)
    (out / f"{group}_summary.md").write_text(summary, encoding="utf-8")
    print("\n" + summary + "\n")

    # ---- chart ----
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt

        colors = {0: "#257de0", 1: "#f47230", 2: "#00b894"}
        fig, ax = plt.subplots(figsize=(10, 4.5))
        parts = sorted({s[2] for s in samples})
        for p in parts:
            xs = [s[0] for s in samples if s[2] == p and s[5] is not None]
            ys = [s[5] for s in samples if s[2] == p and s[5] is not None]
            ax.plot(xs, ys, lw=2, color=colors.get(p), label=f"partition {p}")
        for n in range(2, a.max_consumers + 1):
            pts = [t for t in ts if by_time[t]["n"] == n]
            if pts:
                ax.axvline(pts[0], color="#999999", ls="--", lw=1)
                ax.text(pts[0], ax.get_ylim()[1] * 0.97, f"  {n} consumers", va="top", color="#666666")
        ax.text(0, ax.get_ylim()[1] * 0.97, "  1 consumer", va="top", color="#666666")
        ax.set_xlabel("seconds since start")
        ax.set_ylabel("consumer lag (messages)")
        ax.set_title(f"Consumer lag as consumers are added ({a.delay * 1000:.0f} ms/message)")
        ax.spines[["top", "right"]].set_visible(False)
        ax.grid(axis="y", color="#eeeeee")
        ax.legend(frameon=False, loc="upper left", bbox_to_anchor=(0, -0.12), ncol=len(parts))
        fig.tight_layout()
        png = out / f"{group}_lag.png"
        fig.savefig(png, dpi=150)
        log("experiment", f"chart saved to {png}")
    except Exception as e:
        log("experiment", f"could not draw chart: {e}")
    log("experiment", f"samples saved to {csv_path}")


if __name__ == "__main__":
    main()
