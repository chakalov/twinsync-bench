"""Turn results/runs.jsonl into the paper's figures and tables."""
import json
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

BENCH = os.path.dirname(os.path.abspath(__file__))
RESULTS = os.path.join(BENCH, "results")
FIGS = os.path.join(RESULTS, "figures")
os.makedirs(FIGS, exist_ok=True)

LABELS = {"crdt": "CRDT (Yjs/pycrdt)", "crdtproto": "CRDT (prototype)",
          "shadow": "Shadow-LWW", "mqtt0": "MQTT bridge QoS 0",
          "mqtt1": "MQTT bridge QoS 1", "mqtt1p": "MQTT QoS 1 (persistent)",
          "mqtt1u": "MQTT QoS 1 (unbounded+batch)",
          "mqcrdta": "CRDT-over-MQTT (stream only)",
          "mqcrdte": "CRDT-over-MQTT (+anti-entropy)"}
MARKERS = {"crdt": "o", "crdtproto": "P", "shadow": "s", "mqtt0": "^", "mqtt1": "v",
           "mqtt1p": "D", "mqtt1u": "X", "mqcrdta": "<", "mqcrdte": ">"}
ORDER = ["mqtt0", "mqtt1", "mqtt1p", "mqtt1u", "shadow", "mqcrdta", "mqcrdte",
         "crdtproto", "crdt"]


def load():
    rows = []
    with open(os.path.join(RESULTS, "runs.jsonl")) as f:
        for line in f:
            if line.strip():
                rows.append(json.loads(line))
    df = pd.json_normalize(rows)
    if "edge_host" not in df.columns:
        df["edge_host"] = "local"
    df["edge_host"] = df["edge_host"].fillna("local")
    df["loss_pct"] = 100 * df["lost"] / df["acked"]
    df["avail_pct"] = 100 * df["acked_part"] / df["attempted_part"].replace(0, pd.NA)
    return df


def s1_figures(df):
    s1 = df[df.scenario == "s1"]
    for metric, ylabel, fname, logy in [
        ("loss_pct", "Acknowledged telemetry lost (%)", "fig1-loss-vs-outage.png", False),
        ("conv_time_s", "Convergence time after heal (s)", "fig2-convergence.png", False),
        ("wan_bytes", "Total WAN traffic (bytes)", "fig3-wan-bytes.png", True),
    ]:
        fig, ax = plt.subplots(figsize=(5.2, 3.4))
        for sys_ in [s for s in ORDER if s in set(s1.system)]:
            g = s1[s1.system == sys_].groupby("outage")[metric]
            mean, std = g.mean(), g.std()
            ax.errorbar(mean.index, mean.values, yerr=std.values, label=LABELS[sys_],
                        marker=MARKERS[sys_], capsize=3, linewidth=1.2, markersize=5)
        ax.set_xlabel("Partition duration (s)")
        ax.set_ylabel(ylabel)
        if logy:
            ax.set_yscale("log")
        ax.grid(True, alpha=0.3)
        ax.legend(fontsize=8)
        fig.tight_layout()
        fig.savefig(os.path.join(FIGS, fname), dpi=200)
        plt.close(fig)


def table(df, cols, group, out_lines, title):
    out_lines.append(f"\n## {title}\n")
    agg = df.groupby(group)[cols].agg(["mean", "std"]).round(2)
    out_lines.append(agg.to_markdown())
    out_lines.append("")


def main():
    """Write summary.md and the S1 figures.

    Figures and tables are computed from the primary (emulated, edge_host ==
    "local") testbed; physical-testbed (pi) runs are used only for the
    separate validation comparison below.
    """
    full = load()
    df = full[full.edge_host == "local"]
    lines = ["# Benchmark summary", f"\nRuns: {len(full)} ({len(df)} local, "
             f"{len(full) - len(df)} physical-testbed validation)\n"]

    pi = full[full.edge_host != "local"]
    if len(pi):
        val = df[df.scenario == "s1"].groupby(["system", "outage"])["loss_pct"].mean().rename("mac")
        valp = pi[pi.scenario == "s1"].groupby(["system", "outage"])["loss_pct"].mean().rename("pi")
        cmp_ = pd.concat([val, valp], axis=1).dropna().round(1)
        lines.append("\n## Validation: emulated (mac) vs physical (pi) — S1 mean loss %\n")
        lines.append(cmp_.to_markdown())
        lines.append("")

    s1 = df[df.scenario == "s1"]
    if len(s1):
        s1_figures(df)
        cols = ["acked", "delivered", "lost", "loss_pct", "avail_pct",
                "conv_time_s", "wan_bytes", "edge_rss_peak"]
        if "fresh_time_s" in s1.columns:
            cols.insert(6, "fresh_time_s")
        table(s1, cols, ["system", "outage"], lines, "S1: partition-duration sweep")

    s2 = df[df.scenario == "s2"]
    if len(s2):
        cols = [c for c in s2.columns if c.startswith("conflict.")]
        table(s2, cols + ["lost"], ["system"], lines, "S2: concurrent conflicting writes (60 s partition)")

    s3 = df[df.scenario == "s3"]
    if len(s3):
        table(s3, ["attempted", "acked", "delivered", "lost", "conv_time_s"],
              ["system"], lines, "S3: edge-process crash (kill -9, 10 s downtime)")

    out = os.path.join(RESULTS, "summary.md")
    with open(out, "w") as f:
        f.write("\n".join(str(x) for x in lines))
    print(f"wrote {out} and figures to {FIGS}")


if __name__ == "__main__":
    main()
