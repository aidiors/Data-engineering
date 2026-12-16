import csv
import json
import os
import platform
import subprocess
import sys
import time

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition

from common import (
    ART,
    BROKER,
    DECISION_GROUP,
    ROOT,
    TABLE,
    catalog,
    dump,
    event,
    now,
    read,
)


def command(*args):
    result = subprocess.run(
        args, cwd=ROOT, capture_output=True, text=True, encoding="utf-8", check=True
    )
    return result.stdout + result.stderr


def cli_lag(label):
    output = command(
        "docker",
        "compose",
        "exec",
        "-T",
        "kafka",
        "/opt/kafka/bin/kafka-consumer-groups.sh",
        "--bootstrap-server",
        "kafka:9092",
        "--describe",
        "--group",
        DECISION_GROUP,
    )
    (ART / f"lag_{label}.txt").write_text(output, encoding="utf-8")


def events(filename):
    path = ART / filename
    result = []
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            try:
                result.append(json.loads(line))
            except json.JSONDecodeError:
                pass
    return result


def saved_count():
    records = events("sink.jsonl")
    return records[-1]["rows"] if records else 0


def committed_offset(observer, partition):
    for attempt in range(30):
        try:
            return observer.committed([partition], timeout=15)[0].offset
        except KafkaException as error:
            if error.args[0].code() not in (
                KafkaError.NOT_COORDINATOR,
                KafkaError.COORDINATOR_NOT_AVAILABLE,
                KafkaError.COORDINATOR_LOAD_IN_PROGRESS,
            ):
                raise
            if attempt == 29:
                raise
            time.sleep(0.5)


def main():
    cat = catalog()
    if cat.table_exists(TABLE) or (ART / "sent.json").exists():
        raise RuntimeError("Run requires a fresh answers table and fresh Kafka topics")
    observer = Consumer(
        {"bootstrap.servers": BROKER, "group.id": DECISION_GROUP, "enable.auto.commit": False}
    )
    partition = TopicPartition("vacancies", 0)
    _, initial_end = observer.get_watermark_offsets(partition, timeout=30, cached=False)
    if initial_end:
        raise RuntimeError("Vacancies topic is not empty")
    handles = []
    workers = []

    def start(script, filename):
        handle = (ART / filename).open("wb")
        handles.append(handle)
        env = {**os.environ, "PYTHONUTF8": "1"}
        process = subprocess.Popen(
            [sys.executable, "-u", script],
            cwd=ROOT,
            stdout=handle,
            stderr=subprocess.STDOUT,
            env=env,
        )
        workers.append(process)
        return process

    samples = []
    started = time.monotonic()
    failure = None
    resumed = False
    pause_started = None
    pause_seconds = 0
    try:
        sink = start("sink.py", "sink.jsonl")
        decision = start("decision.py", "decision_before.jsonl")
        producer = start("producer.py", "producer.jsonl")
        producer.wait(timeout=60)
        if producer.returncode:
            raise RuntimeError("Producer failed")
        next_sample = 0
        while saved_count() < 150:
            current = time.monotonic()
            if current - started > 3600:
                raise TimeoutError("Pipeline did not finish in one hour")
            if sink.poll() is not None:
                raise RuntimeError("Sink exited")
            if decision.poll() is not None and (failure is None or resumed):
                raise RuntimeError("Decision service exited")
            if current >= next_sample:
                committed = committed_offset(observer, partition)
                _, end = observer.get_watermark_offsets(partition, timeout=15, cached=False)
                saved = saved_count()
                sample = {
                    "at": now(),
                    "elapsed_seconds": current - started,
                    "end_offset": end,
                    "committed_offset": max(0, committed),
                    "group_lag": end - max(0, committed),
                    "iceberg_rows": saved,
                    "pipeline_lag": end - saved,
                    "phase": "paused" if failure and not resumed else "running",
                }
                samples.append(sample)
                dump(ART / "metrics.json", samples)
                event("metric", **sample)
                next_sample = current + 5
            if failure is None and saved_count() >= 75:
                decision.kill()
                decision.wait(timeout=10)
                pause_started = time.monotonic()
                committed = committed_offset(observer, partition)
                failure = {
                    "killed_at": now(),
                    "pid": decision.pid,
                    "rows_at_kill": saved_count(),
                    "committed_at_kill": committed,
                    "exit_code": decision.returncode,
                }
                dump(ART / "restart.json", failure)
                event("killed", **failure)
                cli_lag("stopped")
            elif failure is not None and not resumed and current - pause_started >= 120:
                failure["committed_before_restart"] = committed_offset(observer, partition)
                failure["rows_before_restart"] = saved_count()
                decision = start("decision.py", "decision_after.jsonl")
                pause_seconds = time.monotonic() - pause_started
                failure.update(
                    {
                        "restarted_at": now(),
                        "pause_seconds": pause_seconds,
                        "restart_pid": decision.pid,
                    }
                )
                resumed = True
                dump(ART / "restart.json", failure)
                event("restarted", **failure)
            time.sleep(0.1)
        elapsed = time.monotonic() - started
        cli_lag("finished")
        assert failure is not None and resumed
        after = [r for r in events("decision_after.jsonl") if r.get("event") == "inference_start"]
        failure["first_offset_after_restart"] = after[0]["offset"]
        failure["resumed_from_committed"] = after[0]["offset"] == failure["committed_at_kill"]
        assert failure["resumed_from_committed"]
        assert failure["committed_at_kill"] == failure["committed_before_restart"]
        dump(ART / "restart.json", failure)
        table = cat.load_table(TABLE)
        result = table.scan().to_arrow().sort_by([("vacancy_id", "ascending")])
        rows = result.to_pylist()
        expected = set(read("sent.json")["ids"])
        actual = [r["vacancy_id"] for r in rows]
        check = {
            "sent": len(expected),
            "rows": len(rows),
            "unique_ids": len(set(actual)),
            "missing_ids": sorted(expected - set(actual)),
            "extra_ids": sorted(set(actual) - expected),
            "duplicates": len(actual) - len(set(actual)),
            "columns": result.column_names,
            "table": TABLE,
            "snapshot_id": table.current_snapshot().snapshot_id,
        }
        assert check["sent"] == check["rows"] == check["unique_ids"] == 150
        assert not check["missing_ids"] and not check["extra_ids"] and check["duplicates"] == 0
        dump(ART / "integrity.json", check)
        dump(ART / "answers.json", rows)
        with (ART / "answers.csv").open("w", encoding="utf-8-sig", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=result.column_names)
            writer.writeheader()
            writer.writerows(rows)
        active = elapsed - pause_seconds
        dump(
            ART / "run.json",
            {
                "finished_at": now(),
                "rows": len(rows),
                "elapsed_seconds": elapsed,
                "pause_seconds": pause_seconds,
                "active_seconds": active,
                "vacancies_per_minute_wall": 150 * 60 / elapsed,
                "vacancies_per_minute_active": 150 * 60 / active,
                "max_group_lag": max(r["group_lag"] for r in samples),
                "max_pipeline_lag": max(r["pipeline_lag"] for r in samples),
                "final_group_lag": 150 - committed_offset(observer, partition),
                "final_pipeline_lag": 150 - len(rows),
                "python": sys.version,
                "platform": platform.platform(),
            },
        )
        (ART / "topics.txt").write_text(
            command(
                "docker",
                "compose",
                "exec",
                "-T",
                "kafka",
                "/opt/kafka/bin/kafka-topics.sh",
                "--bootstrap-server",
                "kafka:9092",
                "--describe",
            ),
            encoding="utf-8",
        )
        event("finished", **check)
    finally:
        for process in workers:
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=15)
        for handle in handles:
            handle.close()
        observer.close()


if __name__ == "__main__":
    main()
