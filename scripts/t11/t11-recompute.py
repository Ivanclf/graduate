#!/usr/bin/env python3
"""Independently verify T11 evidence and build summary.csv from rounds.csv + raw logs.

This module intentionally does not import PowerShell, project classes, or any third-party
package. It parses the unmodified stdout of the two official producer tools and the two
small readiness probes, then recomputes every derived number stored in rounds.csv.

Usage:
    python scripts/t11/t11-recompute.py experiments/T11-evidence/<run>
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import math
import os
import pathlib
import re
import statistics
import sys
from collections import defaultdict
from typing import Any, Iterable


SYSTEMS = ("mq", "rabbitmq", "kafka")

RAW_COLUMNS = [
    "run_id", "sequence", "round", "message_size_bytes", "system", "queue_or_topic",
    "messages_requested", "producer_exit_code", "producer_wall_ms", "tool_wall_ms",
    "throughput_msg_s", "throughput_mib_s",
    "p50_ms", "p75_ms", "p95_ms", "p99_ms", "p999_ms", "max_latency_ms", "avg_latency_ms",
    "kafka_records_per_request_avg", "kafka_record_queue_time_avg_ms",
    "kafka_request_latency_avg_ms", "kafka_batch_size_avg_bytes",
    "broker_cpu_before_usec", "broker_cpu_after_usec", "broker_cpu_used_ms",
    "broker_cpu_cores_avg", "broker_cpu_percent", "broker_cpu_ms_per_1000_messages",
    "memory_current_before_bytes", "memory_peak_before_bytes", "memory_current_after_bytes",
    "memory_peak_after_bytes", "memory_anon_after_bytes", "memory_file_after_bytes",
    "memory_file_dirty_after_bytes",
    "prekill_messages", "recovered_messages", "probe_internal_elapsed_ms", "recovery_ms",
    "producer_log", "recovery_log", "broker_log",
]

# (summary column name, raw rounds.csv column)
SUMMARY_METRICS = (
    ("throughput_msg_s", "throughput_msg_s"), ("p50_ms", "p50_ms"),
    ("p95_ms", "p95_ms"), ("p99_ms", "p99_ms"),
    ("broker_cpu_cores_avg", "broker_cpu_cores_avg"),
    ("broker_cpu_ms_per_1000_messages", "broker_cpu_ms_per_1000_messages"),
    ("broker_memory_peak_bytes", "memory_peak_after_bytes"), ("recovery_ms", "recovery_ms"),
)

SUMMARY_COLUMNS = ["system", "message_size_bytes", "rounds"]
for _metric_name, _raw_column in SUMMARY_METRICS:
    SUMMARY_COLUMNS.extend((f"{_metric_name}_median", f"{_metric_name}_min", f"{_metric_name}_max"))

_NUM = r"[0-9][0-9,]*(?:\.[0-9]+)?"
_AMQP_FINAL = re.compile(
    rf"confirm latency min/median/75th/95th/99th/max\s+"
    rf"({_NUM})/({_NUM})/({_NUM})/({_NUM})/({_NUM})/({_NUM})\s+(?:µs|μs|us)\s*$",
    re.MULTILINE,
)
_AMQP_RATE = re.compile(rf"sending rate avg:\s*({_NUM})\s+msg/s\s*$", re.MULTILINE)
_AMQP_NACK = re.compile(rf"nacked:\s*({_NUM})\s+msg/s")
_AMQP_SERIES = re.compile(r"min/median/75th/95th/99th/max confirm latency:")

_KAFKA_SUMMARY = re.compile(
    r"(?P<records>\d+) records sent, (?P<rate>[0-9.]+) records/sec "
    r"\((?P<mib>[0-9.]+) MB/sec\), (?P<avg>[0-9.]+) ms avg latency, "
    r"(?P<max>[0-9.]+) ms max latency, (?P<p50>\d+) ms 50th, (?P<p95>\d+) ms 95th, "
    r"(?P<p99>\d+) ms 99th, (?P<p999>\d+) ms 99\.9th\."
)
_KAFKA_METRIC = re.compile(
    r"^producer-metrics:([a-z0-9.-]+):\{[^}\r\n]+\}\s*:\s*([^\r\n]+)\r?$", re.MULTILINE
)


def _number(text: str) -> float:
    value = float(text.replace(",", ""))
    if not math.isfinite(value):
        raise ValueError(f"non-finite number in tool output: {text!r}")
    return value


def parse_amqp_log(text: str) -> dict[str, float]:
    """Parse RabbitMQ PerfTest 2.24.0 compact stdout, including its final cumulative summary.

    The interval lines and final summary have different shapes. We deliberately select the
    final ``confirm latency min/median/...`` line, never the last interval line.
    """
    finals = _AMQP_FINAL.findall(text)
    rates = _AMQP_RATE.findall(text)
    if len(finals) != 1:
        raise ValueError(f"expected exactly one AMQP final confirm-latency summary, got {len(finals)}")
    if len(rates) != 1:
        raise ValueError(f"expected exactly one AMQP final sending-rate summary, got {len(rates)}")
    nacks = [_number(value) for value in _AMQP_NACK.findall(text)]
    if any(value != 0.0 for value in nacks):
        raise ValueError(f"AMQP producer reported non-zero nacked rate(s): {nacks}")
    series_count = len(_AMQP_SERIES.findall(text))
    minimum, median, p75, p95, p99, maximum = (_number(value) for value in finals[0])
    values = [minimum, median, p75, p95, p99, maximum]
    if values != sorted(values) or minimum < 0 or median <= 0:
        raise ValueError(f"invalid AMQP latency order: {values}")
    return {
        "throughput_msg_s": _number(rates[0]),
        "p50_ms": median / 1000.0,
        "p75_ms": p75 / 1000.0,
        "p95_ms": p95 / 1000.0,
        "p99_ms": p99 / 1000.0,
        "max_latency_ms": maximum / 1000.0,
        "series_count": float(series_count),
    }


def parse_kafka_log(text: str) -> dict[str, Any]:
    """Parse Kafka 4.0 kafka-producer-perf-test.sh stdout plus --print-metrics.

    The official tool may be rendered with a newline in the middle of its single summary
    sentence, so whitespace is collapsed before matching. Metric values must be finite.
    """
    flat = re.sub(r"\s+", " ", text).strip()
    summaries = list(_KAFKA_SUMMARY.finditer(flat))
    if len(summaries) != 1:
        raise ValueError(f"expected exactly one Kafka 'records sent' summary, got {len(summaries)}")
    match = summaries[0]
    wanted_metrics = {"records-per-request-avg", "record-queue-time-avg", "request-latency-avg", "batch-size-avg"}
    metrics: dict[str, float] = {}
    for name, raw_value in _KAFKA_METRIC.findall(text):
        if name in wanted_metrics:
            value = _number(raw_value.strip())
            if name in metrics:
                raise ValueError(f"duplicate Kafka metric: {name}")
            metrics[name] = value
    result = {
        "records": int(match.group("records")),
        "throughput_msg_s": _number(match.group("rate")),
        "reported_mib_s": _number(match.group("mib")),
        "avg_latency_ms": _number(match.group("avg")),
        "max_latency_ms": _number(match.group("max")),
        "p50_ms": float(int(match.group("p50"))),
        "p95_ms": float(int(match.group("p95"))),
        "p99_ms": float(int(match.group("p99"))),
        "p999_ms": float(int(match.group("p999"))),
        "metrics": metrics,
    }
    if not (result["p50_ms"] <= result["p95_ms"] <= result["p99_ms"]
            <= result["p999_ms"] <= result["max_latency_ms"]
            and result["avg_latency_ms"] <= result["max_latency_ms"]):
        raise ValueError("inconsistent Kafka latency summary")
    return result


def parse_probe_log(text: str, expected_kind: str | None = None) -> dict[str, Any]:
    """Parse the final key=value lines emitted by either readiness probe."""
    kinds = [line.strip().partition("=")[2] for line in text.splitlines()
             if line.lstrip().startswith("PROBE_KIND=")]
    if expected_kind is not None and kinds != [expected_kind]:
        raise ValueError(f"expected one {expected_kind} probe, got {kinds!r}")
    if kinds and kinds not in (["amqp"], ["kafka"]):
        raise ValueError(f"invalid probe kind: {kinds!r}")
    records = [line for line in text.splitlines() if line.lstrip().startswith("status=")]
    if len(records) != 1:
        raise ValueError(f"expected one probe status line, got {len(records)}")
    fields: dict[str, str] = {}
    for key, value in re.findall(r"(?:^|\s)([A-Za-z_]+)=([^\s]+)", records[0]):
        if key in fields:
            raise ValueError(f"duplicate probe field: {key}")
        fields[key] = value
    if fields.get("status") != "ready":
        raise ValueError(f"probe not ready: status={fields.get('status')!r}")
    for key in ("expected", "observed", "attempts", "elapsed_probe_ms"):
        if key not in fields or not re.fullmatch(r"[0-9]+", fields[key]):
            raise ValueError(f"probe output missing nonnegative integer {key!r}")
    if int(fields["attempts"]) < 1 or int(fields["observed"]) != int(fields["expected"]):
        raise ValueError("inconsistent ready probe count or attempts")
    offsets = "beginning" in fields or "end" in fields
    if kinds == ["amqp"] and offsets:
        raise ValueError("unexpected Kafka offsets in AMQP probe")
    if kinds == ["kafka"] or offsets:
        if fields.get("beginning") != "0" or fields.get("end") != fields["observed"]:
            raise ValueError("inconsistent Kafka probe offsets")
    return {
        "status": fields["status"],
        "expected": int(fields["expected"]),
        "observed": int(fields["observed"]),
        "attempts": int(fields["attempts"]),
        "elapsed_probe_ms": int(fields["elapsed_probe_ms"]),
    }


def summarize(values: Iterable[float]) -> dict[str, float]:
    data = [float(value) for value in values]
    if not data:
        raise ValueError("cannot summarize an empty sample")
    if any(not math.isfinite(value) for value in data):
        raise ValueError("cannot summarize non-finite values")
    return {"median": float(statistics.median(data)), "min": min(data), "max": max(data)}


def _read_csv(path: pathlib.Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        fieldnames = reader.fieldnames or []
        rows = list(reader)
    return fieldnames, rows


class Audit:
    def __init__(self) -> None:
        self.checks = 0
        self.failures: list[str] = []
        self.notes: list[str] = []

    def check(self, condition: bool, description: str) -> bool:
        self.checks += 1
        if not condition:
            self.failures.append(description)
            self.notes.append(f"FAIL {description}")
        return bool(condition)

    def close(self, actual: float, expected: float, tolerance: float, description: str) -> bool:
        return self.check(
            math.isfinite(actual) and abs(actual - expected) <= tolerance,
            f"{description}: actual={actual!r}, expected={expected!r}, tolerance={tolerance!r}",
        )


def _f(row: dict[str, str], key: str) -> float:
    value = row.get(key, "")
    if value is None or str(value).strip() == "":
        raise ValueError(f"missing numeric field {key}")
    return _number(str(value))


def _i(row: dict[str, str], key: str) -> int:
    value = row.get(key, "")
    if value is None or not re.fullmatch(r"-?\d+", str(value)):
        raise ValueError(f"missing integer field {key}: {value!r}")
    return int(value)


def _resolve_log(root: pathlib.Path, row: dict[str, str], key: str) -> pathlib.Path:
    relative = row.get(key, "")
    if not relative or pathlib.PurePosixPath(relative).is_absolute() or "\\" in relative:
        raise ValueError(f"{key} is not a relative POSIX path: {relative!r}")
    path = (root / pathlib.PurePosixPath(relative)).resolve()
    if root.resolve() not in path.parents:
        raise ValueError(f"{key} escapes run directory: {relative!r}")
    if not path.is_file() or path.stat().st_size == 0:
        raise ValueError(f"{key} missing/empty: {relative!r}")
    return path


def verify(root: pathlib.Path) -> Audit:
    audit = Audit()
    run_path = root / "run.json"
    audit.check(run_path.is_file(), "run.json exists")
    if not run_path.is_file():
        return audit
    run = json.loads(run_path.read_text(encoding="utf-8"))
    run_id = run["run_id"]
    rounds = int(run["rounds"])
    sizes = sorted(int(x) for x in run["message_sizes"])
    messages = int(run["messages_per_round"])
    audit.check(rounds >= 1 and messages >= 1 and sizes and all(x > 0 for x in sizes),
                "run.json declares positive rounds/messages/sizes")
    audit.check(tuple(run.get("systems", [])) == SYSTEMS, "run.json systems are mq, rabbitmq, kafka in order")
    expected_rows = rounds * len(sizes) * len(SYSTEMS)

    fields, raw = _read_csv(root / "rounds.csv")
    legacy_fields = [column for column in RAW_COLUMNS if column != "tool_wall_ms"]
    audit.check(fields == RAW_COLUMNS or fields == legacy_fields,
                "rounds.csv header exactly equals audited schema (new or legacy without tool_wall_ms)")
    audit.check(len(raw) == expected_rows, f"rounds.csv row count {len(raw)} == expected {expected_rows}")
    combos: dict[tuple[str, int], list[int]] = defaultdict(list)
    seen_sequences: list[int] = []
    verified_rows: list[dict[str, str]] = []

    for index, row in enumerate(raw):
        tag = f"row[{index + 1}] {row.get('system')} size={row.get('message_size_bytes')} round={row.get('round')}"
        try:
            system = row["system"]
            size = _i(row, "message_size_bytes")
            round_number = _i(row, "round")
            sequence = _i(row, "sequence")
            seen_sequences.append(sequence)
            audit.check(sequence == index + 1,
                        f"{tag}: sequence matches chronological file order {index + 1}")
            combos[(system, size)].append(round_number)
            audit.check(row["run_id"] == run_id, f"{tag}: run_id binding")
            audit.check(system in SYSTEMS and size in sizes and 1 <= round_number <= rounds,
                        f"{tag}: matrix coordinate is declared")
            audit.check(_i(row, "messages_requested") == messages, f"{tag}: messages_requested={messages}")
            audit.check(_i(row, "producer_exit_code") == 0, f"{tag}: producer exited zero")
            expected_target = f"t11-{run['run_tag']}-{system}-s{size}-r{round_number}"
            audit.check(row["queue_or_topic"] == expected_target, f"{tag}: expected {expected_target}")
            audit.check(None not in row, f"{tag}: no extra CSV columns")
            expected_logs = {
                "producer_log": f"logs/producer-{system}-{size}-r{round_number}.log",
                "recovery_log": f"logs/recovery-{system}-{size}-r{round_number}.log",
                "broker_log": f"logs/broker-{system}-{size}-r{round_number}.log",
            }
            for key, expected_name in expected_logs.items():
                audit.check(row.get(key) == expected_name,
                            f"{tag}: {key} must be {expected_name}")
            wall_ms = _f(row, "producer_wall_ms")
            tool_wall_text = row.get("tool_wall_ms", "")
            if fields == RAW_COLUMNS:
                audit.check(bool(tool_wall_text),
                            f"{tag}: new schema rows must carry tool_wall_ms")
            audit.check(wall_ms > 0, f"{tag}: positive producer wall duration")
            throughput = _f(row, "throughput_msg_s")
            audit.check(throughput > 0, f"{tag}: positive throughput")
            audit.close(_f(row, "throughput_mib_s"), throughput * size / 1048576.0, 5e-6,
                        f"{tag}: throughput MiB/s formula")

            producer_path = _resolve_log(root, row, "producer_log")
            producer_text = producer_path.read_text(encoding="utf-8-sig", errors="strict")
            if system in ("mq", "rabbitmq"):
                parsed = parse_amqp_log(producer_text)
                audit.close(throughput, parsed["throughput_msg_s"], 1e-9, f"{tag}: AMQP throughput")
                for field in ("p50_ms", "p75_ms", "p95_ms", "p99_ms", "max_latency_ms"):
                    audit.close(_f(row, field), parsed[field], 1e-9, f"{tag}: AMQP {field}")
                audit.check(row.get("p999_ms", "") == "" and row.get("avg_latency_ms", "") == "",
                            f"{tag}: fields absent from PerfTest summary stay blank")
                for field in ("kafka_records_per_request_avg", "kafka_record_queue_time_avg_ms",
                              "kafka_request_latency_avg_ms", "kafka_batch_size_avg_bytes"):
                    audit.check(row.get(field, "") == "", f"{tag}: Kafka-only {field} stays blank")
            elif system == "kafka":
                parsed = parse_kafka_log(producer_text)
                audit.check(parsed["records"] == messages,
                            f"{tag}: Kafka records sent {parsed['records']} == {messages}")
                audit.close(throughput, parsed["throughput_msg_s"], 1e-9, f"{tag}: Kafka throughput")
                for field in ("p50_ms", "p95_ms", "p99_ms", "p999_ms", "max_latency_ms", "avg_latency_ms"):
                    audit.close(_f(row, field), parsed[field], 1e-9, f"{tag}: Kafka {field}")
                audit.check(row.get("p75_ms", "") == "", f"{tag}: Kafka p75 field blank")
                metrics = parsed["metrics"]
                expected_metrics = {
                    "kafka_records_per_request_avg": "records-per-request-avg",
                    "kafka_record_queue_time_avg_ms": "record-queue-time-avg",
                    "kafka_request_latency_avg_ms": "request-latency-avg",
                    "kafka_batch_size_avg_bytes": "batch-size-avg",
                }
                for column, metric_name in expected_metrics.items():
                    audit.check(metric_name in metrics, f"{tag}: Kafka metrics includes {metric_name}")
                    if metric_name in metrics:
                        audit.close(_f(row, column), metrics[metric_name], 1e-9,
                                    f"{tag}: Kafka official metric {metric_name}")
                if "records-per-request-avg" in metrics:
                    audit.check(metrics["records-per-request-avg"] == 1.0,
                                f"{tag}: Kafka sends exactly one record per request")
                if "record-queue-time-avg" in metrics:
                    audit.check(0.0 <= metrics["record-queue-time-avg"] < 1.0,
                                f"{tag}: Kafka client queueing avg below 1 ms")
                reported_mib = parsed["reported_mib_s"]
                audit.check(abs(reported_mib - parsed["throughput_msg_s"] * size / 1048576.0) <= 0.051,
                            f"{tag}: Kafka printed MB/s is the one-decimal rendering of records*size")

            before_cpu = _i(row, "broker_cpu_before_usec")
            after_cpu = _i(row, "broker_cpu_after_usec")
            audit.check(before_cpu > 0 and after_cpu > before_cpu, f"{tag}: cgroup CPU counter advanced")
            used_ms = (after_cpu - before_cpu) / 1000.0
            if tool_wall_text:
                tool_wall_ms = _f(row, "tool_wall_ms")
                audit.check(0 < tool_wall_ms <= wall_ms,
                            f"{tag}: tool internal window fits inside producer wall")
                audit.close(tool_wall_ms, messages * 1000.0 / throughput, 0.01,
                            f"{tag}: tool_wall_ms equals the messages/throughput window")
            # The cgroup CPU delta spans the whole producer docker run, so its matching
            # denominator is always producer_wall_ms; tool_wall_ms is informational only.
            cores = (after_cpu - before_cpu) / (wall_ms * 1000.0)
            audit.close(_f(row, "broker_cpu_used_ms"), used_ms, 5e-4, f"{tag}: broker CPU ms formula")
            audit.close(_f(row, "broker_cpu_cores_avg"), cores, 5e-7, f"{tag}: broker cores formula")
            audit.close(_f(row, "broker_cpu_percent"), cores * 100.0, 5e-5, f"{tag}: broker CPU percent formula")
            audit.close(_f(row, "broker_cpu_ms_per_1000_messages"), used_ms / messages * 1000.0,
                        5e-4, f"{tag}: broker CPU per 1000 messages formula")
            for field in ("memory_current_before_bytes", "memory_peak_before_bytes",
                          "memory_current_after_bytes", "memory_peak_after_bytes",
                          "memory_anon_after_bytes", "memory_file_after_bytes",
                          "memory_file_dirty_after_bytes"):
                audit.check(_i(row, field) >= 0, f"{tag}: {field} non-negative")
            audit.check(_i(row, "memory_peak_after_bytes") >= _i(row, "memory_peak_before_bytes"),
                        f"{tag}: cgroup memory.peak did not shrink")
            audit.check(_i(row, "memory_peak_after_bytes") >= _i(row, "memory_current_after_bytes"),
                        f"{tag}: peak covers final current")
            audit.check(_i(row, "memory_anon_after_bytes") <= _i(row, "memory_current_after_bytes"),
                        f"{tag}: anon is a subset of current")
            audit.check(_i(row, "memory_file_after_bytes") <= _i(row, "memory_current_after_bytes"),
                        f"{tag}: file is a subset of current")

            recovery_path = _resolve_log(root, row, "recovery_log")
            audit.check(recovery_path.name.startswith("recovery-") and recovery_path.suffix == ".log",
                        f"{tag}: recovery_log is a recovery-*.log evidence file")
            # The caller stores the pre-kill probe under the matching prekill-* sibling.
            # Requiring both fixed names and distinct resolved paths prevents a row from
            # pointing recovery_log at a prekill file and reusing one probe for both checks.
            prekill_relative = recovery_path.relative_to(root.resolve()).with_name(
                recovery_path.name.replace("recovery-", "prekill-", 1))
            prekill_path = _resolve_log(root, {"prekill_log": prekill_relative.as_posix()},
                                        "prekill_log")
            audit.check(prekill_path.name.startswith("prekill-") and prekill_path.suffix == ".log",
                        f"{tag}: prekill log is a prekill-*.log evidence file")
            audit.check(prekill_path.resolve() != recovery_path.resolve(),
                        f"{tag}: prekill and recovery logs must be distinct files")
            prekill_text = prekill_path.read_text(encoding="utf-8-sig", errors="strict")
            recovery_text = recovery_path.read_text(encoding="utf-8-sig", errors="strict")
            probe_kind = "kafka" if system == "kafka" else "amqp"
            before_probe = parse_probe_log(prekill_text, probe_kind)
            after_probe = parse_probe_log(recovery_text, probe_kind)
            audit.check(before_probe["expected"] == messages and before_probe["observed"] == messages,
                        f"{tag}: pre-kill probe observed exactly {messages}")
            audit.check(after_probe["expected"] == messages and after_probe["observed"] == messages,
                        f"{tag}: recovery probe observed exactly {messages}")
            audit.check(_i(row, "prekill_messages") == before_probe["observed"],
                        f"{tag}: prekill_messages equals probe observation")
            audit.check(_i(row, "recovered_messages") == after_probe["observed"],
                        f"{tag}: recovered_messages equals probe observation")
            recovery_ms = _f(row, "recovery_ms")
            internal_ms = _f(row, "probe_internal_elapsed_ms")
            audit.check(_i(row, "probe_internal_elapsed_ms") == after_probe["elapsed_probe_ms"],
                        f"{tag}: probe internal elapsed matches recovery log")
            audit.check(recovery_ms > 0 and internal_ms > 0,
                        f"{tag}: host recovery and probe internal intervals are positive")
            _resolve_log(root, row, "broker_log")
            verified_rows.append(row)
        except Exception as error:  # report every malformed row, continue auditing the rest
            audit.check(False, f"{tag}: unexpected audit error {type(error).__name__}: {error}")

    audit.check(len(seen_sequences) == expected_rows and sorted(seen_sequences) == list(range(1, expected_rows + 1)),
                "sequence numbers are unique 1..row count in chronological order")
    expected_combos = {(system, size) for system in SYSTEMS for size in sizes}
    audit.check(set(combos) == expected_combos, "every system x size combination is present")
    for system in SYSTEMS:
        for size in sizes:
            audit.check(sorted(combos.get((system, size), [])) == list(range(1, rounds + 1)),
                        f"{system}/{size}: rounds are exactly 1..{rounds}")

    if audit.failures or len(verified_rows) != expected_rows:
        return audit

    groups: dict[tuple[str, int], list[dict[str, str]]] = defaultdict(list)
    for row in verified_rows:
        groups[(row["system"], _i(row, "message_size_bytes"))].append(row)
    summary_rows: list[dict[str, str]] = []
    for system in SYSTEMS:
        for size in sizes:
            rows = sorted(groups[(system, size)], key=lambda r: _i(r, "round"))
            summary: dict[str, str] = {"system": system, "message_size_bytes": str(size), "rounds": str(len(rows))}
            for metric, raw_column in SUMMARY_METRICS:
                values = [_f(row, raw_column) for row in rows]
                stats = summarize(values)
                for part in ("median", "min", "max"):
                    formatted = f"{stats[part]:.6f}"
                    summary[f"{metric}_{part}"] = formatted
            summary_rows.append(summary)

    summary_path = root / "summary.csv"
    temporary_summary = root / "summary.csv.tmp"
    with temporary_summary.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=SUMMARY_COLUMNS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(summary_rows)
    os.replace(temporary_summary, summary_path)

    check_fields, reread = _read_csv(summary_path)
    audit.check(check_fields == SUMMARY_COLUMNS, "summary.csv header matches schema")
    audit.check(len(reread) == len(SYSTEMS) * len(sizes), "summary.csv has one row per system x size")
    for row in reread:
        key = (row["system"], _i(row, "message_size_bytes"))
        original = sorted(groups[key], key=lambda r: _i(r, "round"))
        audit.check(_i(row, "rounds") == rounds, f"summary {key}: rounds={rounds}")
        for metric, raw_column in SUMMARY_METRICS:
            expected = summarize([_f(r, raw_column) for r in original])
            for part in ("median", "min", "max"):
                audit.close(_f(row, f"{metric}_{part}"), expected[part], 5e-7,
                            f"summary {key}: {metric}_{part}")
    return audit


def write_verification(root: pathlib.Path, audit: Audit, run_meta: dict[str, Any] | None) -> None:
    result = "PASS" if not audit.failures else "FAIL"
    lines = [
        "# T11 independent verification",
        f"result={result}",
        f"checks={audit.checks}",
        f"failures={len(audit.failures)}",
    ]
    if isinstance(run_meta, dict):
        sizes = run_meta.get("message_sizes")
        lines.extend((
            f"run_id={run_meta.get('run_id', '')}",
            f"rounds={run_meta.get('rounds', '')}",
            f"message_sizes={'|'.join(map(str, sizes)) if isinstance(sizes, list) else ''}",
            f"messages_per_round={run_meta.get('messages_per_round', '')}",
        ))
    lines.append("scope=unmodified producer/probe stdout, raw counters and every derived row; summary recomputed from verified rows")
    if audit.failures:
        lines.append("")
        lines.extend(audit.failures)
    (root / "verification.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")
    payload = {
        "result": result.lower(),
        "checks": audit.checks,
        "failures": audit.failures,
        "run": run_meta or {},
    }
    (root / "verification.json").write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_dir", type=pathlib.Path)
    args = parser.parse_args(argv)
    root = args.run_dir.resolve()
    run_meta: dict[str, Any] | None = None
    if not root.is_dir():
        print(f"missing run directory {root}", file=sys.stderr)
        return 2
    try:
        run_meta = json.loads((root / "run.json").read_text(encoding="utf-8"))
    except Exception:
        pass
    if not (root / "rounds.csv").is_file():
        audit = Audit()
        audit.checks += 1
        audit.failures.append(f"missing {root / 'rounds.csv'}")
        try:
            (root / "summary.csv").unlink()
        except FileNotFoundError:
            pass
        try:
            (root / "summary.csv.tmp").unlink()
        except FileNotFoundError:
            pass
        write_verification(root, audit, run_meta)
        print(f"T11 verification FAIL: missing {root / 'rounds.csv'}", file=sys.stderr)
        return 2
    audit = Audit()
    try:
        audit = verify(root)
    except Exception as error:
        audit.checks += 1
        audit.failures.append(f"unexpected verification error {type(error).__name__}: {error}")
    try:
        (root / "summary.csv.tmp").unlink()
    except FileNotFoundError:
        pass
    if audit.failures:
        try:
            (root / "summary.csv").unlink()
        except FileNotFoundError:
            pass
    write_verification(root, audit, run_meta)
    print(f"T11 verification {('PASS' if not audit.failures else 'FAIL')}: "
          f"{audit.checks} checks, {len(audit.failures)} failures")
    for failure in audit.failures[:30]:
        print(f"FAIL: {failure}", file=sys.stderr)
    return 0 if not audit.failures else 1


if __name__ == "__main__":
    raise SystemExit(main())
