"""Одна задача индексированного Job: считает навыки, пары и тройки в своей части файла.

Номер части берётся из JOB_COMPLETION_INDEX, число частей — из PARTS. Часть i — диапазон байт
[i·size/N, (i+1)·size/N); строка относится к той части, в которой лежит её первый байт, как
в сплитах ДЗ-3. Сам подсчёт выполняет map_task из mapreduce.py ДЗ-3 без изменений.
Счётчики части сохраняются в бакет как k8s/parts/<RUN_ID>/part-NN.json.gz вместе с uid Job,
чтобы объединение не смешало части разных запусков.

Запуск (в поде): python src/k8s_part.py
"""
import csv
import gzip
import json
import os
import signal
import sys
import time

import mapreduce as mr
from config import BUCKET, RAW_KEY, S3_ENDPOINT, s3_client
from podinfo import print_memory_report, print_pod_header

PARTS_PREFIX = "k8s/parts"


def part_key(run_id, idx):
    """Возвращает ключ объекта с результатом части."""
    return f"{PARTS_PREFIX}/{run_id}/part-{idx:02d}.json.gz"


def on_sigterm(signum, frame):
    """Завершает под по SIGTERM: процесс с PID 1 без обработчика сигнал игнорирует."""
    print("Получен SIGTERM: расчёт части прерван, результат не сохранён", flush=True)
    os._exit(143)


def main():
    """Считает одну часть файла и сохраняет её счётчики в хранилище."""
    signal.signal(signal.SIGTERM, on_sigterm)
    idx = int(os.environ["JOB_COMPLETION_INDEX"])
    parts = int(os.environ["PARTS"])
    run_id = os.environ.get("RUN_ID", "indexed")
    print_pod_header()

    t0 = time.perf_counter()
    s3 = s3_client()
    mr._s3 = s3                                    # клиент для map_task, как в воркере ДЗ-3
    size = s3.head_object(Bucket=BUCKET, Key=RAW_KEY)["ContentLength"]
    header = next(csv.reader([mr._get_range(s3, 0, 65535).split(b"\n", 1)[0].decode("utf-8")]))
    cols = (header.index("role"), header.index("name"), header.index("key_skills"))
    start, end = idx * size // parts, (idx + 1) * size // parts
    print(f"Источник: {S3_ENDPOINT}/{BUCKET}/{RAW_KEY} ({size:,} байт)")
    print(f"Часть {idx} из {parts}: байты [{start:,}, {end:,}) — {(end - start) / 2**20:.1f} МиБ")

    # один редьюсер: вся часть в одной партиции; потоковое чтение диапазона
    task = (idx, start, end, size, cols, 1, 1, set(), "exception", False, True)
    _, _, partitions, stats = mr.map_task(task)
    counters = partitions[0]
    print(f"Строк данных: {stats.get('lines', 0):,}; вакансий варианта: {stats.get('variant_vacancies', 0):,}; "
          f"с навыками: {stats.get('with_skills', 0):,}")
    for k, c in zip(mr.K_SIZES, counters):
        print(f"  k={k}: уникальных {len(c):>8,} | сумма частот {sum(c.values()):>9,}")

    doc = {"part": idx, "parts": parts, "start": start, "end": end, "stats": stats,
           "job_uid": os.environ.get("JOB_UID", ""), "pod": os.environ.get("POD_NAME", ""),
           "counters": {f"k{k}": [[*key, n] for key, n in c.items()] for k, c in zip(mr.K_SIZES, counters)}}
    body = gzip.compress(json.dumps(doc, ensure_ascii=False).encode("utf-8"))
    s3.put_object(Bucket=BUCKET, Key=part_key(run_id, idx), Body=body)
    print(f"Сохранено: s3://{BUCKET}/{part_key(run_id, idx)} ({len(body):,} байт)")
    print(f"Время части: {time.perf_counter() - t0:.2f} с")
    print_memory_report()


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8", line_buffering=True)
    main()
