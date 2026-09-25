"""Turn the k6 summary JSONs in bench/results/ into bench/RESULTS.md."""

import json
import platform
import subprocess
from datetime import date
from pathlib import Path

RESULTS = Path(__file__).parent / "results"
OUT = Path(__file__).parent / "RESULTS.md"
BASELINE = {"acks": -1, "linger_ms": 5, "batch": 100, "compression": "none", "msg_bytes": 512}


def load(prefix: str) -> list[dict]:
    return [json.loads(p.read_text()) for p in sorted(RESULTS.glob(f"{prefix}-*.json"))]


def acks_label(acks: int) -> str:
    return {0: "0", 1: "1", -1: "all"}[acks]


def produce_rows(runs: list[dict], factor: str) -> list[str]:
    rows = []
    for run in runs:
        b = run["bench"]
        others = {k: v for k, v in BASELINE.items() if k != factor}
        if any(b[k] != v for k, v in others.items()):
            continue
        m = run["metrics"]
        it = m["iteration_duration"]["values"]
        value = acks_label(b[factor]) if factor == "acks" else b[factor]
        rows.append(
            (
                b[factor] if factor != "compression" else str(b[factor]),
                f"| {value} | {m['kafka_writer_message_count']['values']['rate']:,.0f} "
                f"| {m['kafka_writer_message_bytes']['values']['rate'] / 1e6:,.1f} "
                f"| {it['med']:.1f} | {it['p(95)']:.1f} | {it['p(99)']:.1f} "
                f"| {m['kafka_writer_error_count']['values']['count']:.0f} |",
            )
        )
    order = {"compression": ["none", "lz4", "snappy", "zstd", "gzip"]}
    if factor in order:
        rows.sort(key=lambda r: order[factor].index(r[0]) if r[0] in order[factor] else 99)
    elif factor == "acks":
        rows.sort(key=lambda r: {0: 0, 1: 1, -1: 2}[r[0]])
    else:
        rows.sort(key=lambda r: r[0])
    return [r[1] for r in rows]


def produce_section(runs: list[dict]) -> list[str]:
    if not runs:
        return []
    lines = [
        "## Producer (k6 + xk6-kafka)",
        "",
        "Baseline: `acks=all`, `linger.ms=5`, 100 messages per `produce()` call, no compression, "
        "~512 B claim events, 12 partitions x RF 3 (`min.insync.replicas=2`), 8 VUs. Each table "
        "changes one setting from the baseline. Latency is one `produce()` call (a batch of "
        "messages) until the broker acks.",
        "",
    ]
    for factor, title in [
        ("acks", "Durability: `acks`"),
        ("linger_ms", "Batching delay: `linger.ms`"),
        ("batch", "Messages per produce() call"),
        ("compression", "Compression"),
        ("msg_bytes", "Message size (bytes)"),
    ]:
        rows = produce_rows(runs, factor)
        if not rows:
            continue
        lines += [
            f"### {title}",
            "",
            f"| {factor} | msgs/s | MB/s | p50 ms | p95 ms | p99 ms | errors |",
            "|---|---:|---:|---:|---:|---:|---:|",
            *rows,
            "",
        ]
    return lines


def consume_section(runs: list[dict]) -> list[str]:
    if not runs:
        return []
    lines = [
        "## Consumer group scaling (k6 + xk6-kafka)",
        "",
        "One topic, 12 partitions, preloaded with 1,000,000 messages; N consumers in one group drain "
        "it. Effective throughput = 1,000,000 / drain time (first poll -> last message). "
        '"Redelivered" counts messages read twice because a partition moved between consumers '
        "during a rebalance before its offset was committed.",
        "",
        "| consumers | drain s | effective msgs/s | redelivered |",
        "|---:|---:|---:|---:|",
    ]
    for run in sorted(runs, key=lambda r: r["bench"]["consumers"]):
        b = run["bench"]
        read = run["metrics"]["bench_messages"]["values"]["count"]
        lines.append(
            f"| {b['consumers']} | {b['drain_ms'] / 1000:.2f} | {b['total'] / b['drain_ms'] * 1000:,.0f} "
            f"| {max(read - b['total'], 0):,.0f} |"
        )
    return [*lines, ""]


def extra_section(name: str, title: str) -> list[str]:
    paths = sorted(RESULTS.glob(f"{name}*.md"), key=lambda p: (len(p.name), p.name))
    if not paths:
        return []
    return [f"## {title}", "", *[part for p in paths for part in (p.read_text().strip(), "")]]


def machine() -> str:
    try:
        cpu = subprocess.run(
            ["sysctl", "-n", "machdep.cpu.brand_string"], capture_output=True, text=True, check=True
        ).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        cpu = platform.processor()
    return f"{cpu}, {platform.system()} {platform.release()}"


def main() -> None:
    lines = [
        "# Benchmark results",
        "",
        f"Generated {date.today().isoformat()} by `bench/report.py` on one laptop ({machine()}), with all "
        "three brokers, Postgres and the load generator sharing it in Docker. Absolute numbers are "
        "bounded by that machine; the comparisons between rows are the point.",
        "",
        *produce_section(load("produce")),
        *consume_section(load("consume")),
        *extra_section("adjudicator", "Adjudicator: batch size vs throughput"),
        *extra_section("http", "End to end over HTTP (k6)"),
        *extra_section("chaos", "Broker failure under load"),
    ]
    OUT.write_text("\n".join(lines) + "\n")
    print(f"wrote {OUT}")


if __name__ == "__main__":
    main()
