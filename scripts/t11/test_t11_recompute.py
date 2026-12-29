"""Unit tests for the independent T11 benchmark evidence parser.

Run from the repository root with:
    python -m unittest discover -s scripts/t11 -p "test_*.py" -v
"""

from __future__ import annotations

import importlib.util
import pathlib
import unittest


MODULE_PATH = pathlib.Path(__file__).with_name("t11-recompute.py")
SPEC = importlib.util.spec_from_file_location("t11_recompute", MODULE_PATH)
assert SPEC is not None and SPEC.loader is not None
recompute = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(recompute)


AMQP_OK = """id: t11-smoke, starting producer #0
id: t11-smoke, time 1.000 s, sent: 242 msg/s, confirmed: 241 msg/s, nacked: 0 msg/s, min/median/75th/95th/99th/max confirm latency: 2964/3820/4193/5123/6909/19517 µs
id: t11-smoke, time 2.000 s, sent: 278 msg/s, confirmed: 278 msg/s, nacked: 0 msg/s, min/median/75th/95th/99th/max confirm latency: 2679/3436/3719/4614/5817/9892 µs
test stopped (Producer reached message limit)
id: t11-smoke, sending rate avg: 274 msg/s
id: t11-smoke, receiving rate avg: 0 msg/s
id: t11-smoke, confirm latency min/median/75th/95th/99th/max 2560/3344/3710/4620/6596/19517 µs
"""

KAFKA_OK = """2000 records sent, 465.9 records/sec (0.45 MB/sec), 4.09 ms avg latency, 257.00 ms max latency, 4 ms 50th, 5 ms 95th, 7
 ms 99th, 34 ms 99.9th.
producer-metrics:batch-size-avg:{client-id=perf-producer-client}                            : 1094.000
producer-metrics:record-queue-time-avg:{client-id=perf-producer-client}                     : 0.042
producer-metrics:record-queue-time-max:{client-id=perf-producer-client}                     : 5.000
producer-metrics:records-per-request-avg:{client-id=perf-producer-client}                   : 1.000
producer-metrics:request-latency-avg:{client-id=perf-producer-client}                       : 1.893
producer-metrics:request-latency-max:{client-id=perf-producer-client}                       : 15.000
"""


class AmqpParserTests(unittest.TestCase):
    def test_parses_final_cumulative_summary_not_last_interval(self) -> None:
        parsed = recompute.parse_amqp_log(AMQP_OK)
        self.assertEqual(parsed["throughput_msg_s"], 274.0)
        self.assertEqual(parsed["p50_ms"], 3.344)
        self.assertEqual(parsed["p75_ms"], 3.710)
        self.assertEqual(parsed["p95_ms"], 4.620)
        self.assertEqual(parsed["p99_ms"], 6.596)
        self.assertEqual(parsed["max_latency_ms"], 19.517)
        self.assertEqual(parsed["series_count"], 2)

    def test_rejects_nonzero_nack(self) -> None:
        text = AMQP_OK.replace("nacked: 0 msg/s", "nacked: 1 msg/s", 1)
        with self.assertRaisesRegex(ValueError, "nack"):
            recompute.parse_amqp_log(text)

    def test_rejects_missing_final_summary(self) -> None:
        with self.assertRaisesRegex(ValueError, "summary"):
            recompute.parse_amqp_log("id: t11, sending rate avg: 1 msg/s\n")


class KafkaParserTests(unittest.TestCase):
    def test_rejects_impossible_latency_summary(self) -> None:
        for invalid in (KAFKA_OK.replace("5 ms 95th", "3 ms 95th"),
                        KAFKA_OK.replace("257.00 ms max", "12.00 ms max"),
                        KAFKA_OK.replace("4.09 ms avg", "300.00 ms avg")):
            with self.subTest(invalid=invalid), self.assertRaisesRegex(ValueError, "latency"):
                recompute.parse_kafka_log(invalid)

    def test_parses_wrapped_summary_and_official_metrics(self) -> None:
        parsed = recompute.parse_kafka_log(KAFKA_OK)
        self.assertEqual(parsed["records"], 2000)
        self.assertEqual(parsed["throughput_msg_s"], 465.9)
        self.assertEqual(parsed["avg_latency_ms"], 4.09)
        self.assertEqual(parsed["max_latency_ms"], 257.0)
        self.assertEqual(parsed["p50_ms"], 4.0)
        self.assertEqual(parsed["p95_ms"], 5.0)
        self.assertEqual(parsed["p99_ms"], 7.0)
        self.assertEqual(parsed["p999_ms"], 34.0)
        self.assertEqual(parsed["metrics"]["records-per-request-avg"], 1.0)
        self.assertEqual(parsed["metrics"]["record-queue-time-avg"], 0.042)
        self.assertEqual(parsed["metrics"]["batch-size-avg"], 1094.0)

    def test_rejects_missing_summary(self) -> None:
        with self.assertRaisesRegex(ValueError, "records sent"):
            recompute.parse_kafka_log("producer-metrics:records-per-request-avg:{} : 1.0\n")

    def test_windows_metric_lines_are_recognized_and_duplicates_are_rejected(self) -> None:
        parsed = recompute.parse_kafka_log(KAFKA_OK.replace("\n", "\r\n"))
        self.assertEqual(parsed["metrics"]["records-per-request-avg"], 1.0)
        with self.assertRaises(ValueError):
            recompute.parse_kafka_log(KAFKA_OK + KAFKA_OK.splitlines()[2] + "\n")


class ProbeAndSummaryTests(unittest.TestCase):
    def test_matches_probe_to_system_and_requires_both_kafka_offsets(self) -> None:
        status = "status=ready expected=4 observed=4 attempts=1 elapsed_probe_ms=5"
        kafka = "PROBE_KIND=kafka\r\n" + status
        amqp = "PROBE_KIND=amqp\n" + status
        self.assertEqual(recompute.parse_probe_log(kafka + " beginning=0 end=4", "kafka")["observed"], 4)
        for text in (amqp, kafka, status, "PROBE_KIND=kafka\n" + kafka + " beginning=0 end=4"):
            with self.subTest(text=text), self.assertRaises(ValueError):
                recompute.parse_probe_log(text, "kafka")
        with self.assertRaises(ValueError):
            recompute.parse_probe_log(amqp + " beginning=0 end=4", "amqp")

    def test_rejects_mixed_or_inconsistent_probe_records(self) -> None:
        valid = "status=ready expected=4 observed=4 attempts=1 elapsed_probe_ms=5"
        for text in (valid + "\nstatus=ready", valid + " observed=4",
                     valid.replace("observed=4", "observed=3"),
                     valid.replace("attempts=1", "attempts=0"),
                     valid + " beginning=1 end=4"):
            with self.subTest(text=text), self.assertRaises(ValueError):
                recompute.parse_probe_log(text)

    def test_probe_requires_ready_and_exact_observed_count(self) -> None:
        parsed = recompute.parse_probe_log(
            "PROBE_KIND=amqp\nPROBE_STARTED=1\nstatus=ready expected=6000 observed=6000 "
            "attempts=3 elapsed_probe_ms=25\n"
        )
        self.assertEqual(parsed["status"], "ready")
        self.assertEqual(parsed["observed"], 6000)
        self.assertEqual(parsed["elapsed_probe_ms"], 25)
        with self.assertRaisesRegex(ValueError, "not ready"):
            recompute.parse_probe_log("PROBE_KIND=amqp\nstatus=timeout observed=0\n")

    def test_median_and_range_use_all_rounds(self) -> None:
        stats = recompute.summarize([100.0, 300.0, 200.0, 500.0, 400.0])
        self.assertEqual(stats["median"], 300.0)
        self.assertEqual(stats["min"], 100.0)
        self.assertEqual(stats["max"], 500.0)


if __name__ == "__main__":
    unittest.main()
