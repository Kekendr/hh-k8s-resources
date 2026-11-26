"""Объединяет счётчики частей индексированного Job и сверяет итог с ДЗ-3.

Читает k8s/parts/<RUN_ID>/part-*.json.gz, суммирует навыки, пары и тройки, сохраняет итог
в results/<ENGINE>/ тем же write_results из ДЗ-3 и сравнивает топ-10 пар и sha256 с ДЗ-3.

Запуск (в поде): python src/k8s_reduce.py
"""
import gzip
import json
import os
import sys
import time
from collections import Counter

import mapreduce as mr
from config import BUCKET, RAW_KEY, RESULTS_DIR, S3_ENDPOINT, s3_client
from dz3_ref import compare_with_dz3, read_top10
from k8s_part import PARTS_PREFIX, part_key
from podinfo import print_memory_report, print_pod_header


def main():
    """Суммирует части, пишет итог в хранилище и сверяет его с ДЗ-3."""
    parts = int(os.environ["PARTS"])
    run_id = os.environ.get("RUN_ID", "indexed")
    engine = os.environ.get("ENGINE", f"k8s_{run_id}")
    print_pod_header()
    t0 = time.perf_counter()
    s3 = s3_client()

    prefix = f"{PARTS_PREFIX}/{run_id}/"
    keys = [part_key(run_id, i) for i in range(parts)]
    present = {o["Key"] for o in s3.list_objects_v2(Bucket=BUCKET, Prefix=prefix).get("Contents", [])}
    missing = [k for k in keys if k not in present]
    print(f"Хранилище: {S3_ENDPOINT}; нужны части s3://{BUCKET}/{prefix}part-00..{parts - 1:02d}; "
          f"отсутствуют: {len(missing)}")
    if missing:
        sys.exit("Найдены не все части, reduce не выполняется")

    finals = [Counter() for _ in mr.K_SIZES]
    stats = Counter()
    covered, uids = [], set()
    for key in keys:
        doc = json.loads(gzip.decompress(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()))
        covered.append((doc["start"], doc["end"]))
        uids.add(doc.get("job_uid"))
        stats.update({k: v for k, v in doc["stats"].items() if k != "map_seconds"})
        for ki, k in enumerate(mr.K_SIZES):
            finals[ki].update({tuple(row[:-1]): row[-1] for row in doc["counters"][f"k{k}"]})
        print(f"  {key}: байты [{doc['start']:,}, {doc['end']:,}), вакансий варианта "
              f"{doc['stats'].get('variant_vacancies', 0):,}; посчитал под {doc.get('pod')}")
    print(f"Все части записаны одним Job: {len(uids) == 1} (uid {', '.join(sorted(map(str, uids)))})")
    if len(uids) != 1:
        sys.exit("Части от разных запусков, reduce не выполняется")
    covered.sort()
    size = s3.head_object(Bucket=BUCKET, Key=RAW_KEY)["ContentLength"]
    gapless = covered[0][0] == 0 and covered[-1][1] == size and all(
        a[1] == b[0] for a, b in zip(covered, covered[1:]))
    print(f"Части покрывают файл без пропусков и перекрытий: {gapless}")
    if not gapless:
        sys.exit(1)

    digest = mr.canonical_digest(finals)
    summary = {
        "engine": engine, "variant": mr.VARIANT_NAME, "source": f"s3://{BUCKET}/{RAW_KEY}",
        "parts": parts, "data_lines": stats["lines"],
        "variant_vacancies": stats["variant_vacancies"], "vacancies_with_skills": stats["with_skills"],
        "distinct": {f"k{k}": len(c) for k, c in zip(mr.K_SIZES, finals)},
        "total_occurrences": {f"k{k}": sum(c.values()) for k, c in zip(mr.K_SIZES, finals)},
        "sha256": digest,
    }
    print(f"\nСтрок данных: {stats['lines']:,}; вакансий варианта: {stats['variant_vacancies']:,}; "
          f"с навыками: {stats['with_skills']:,}")
    for k, c in zip(mr.K_SIZES, finals):
        print(f"  k={k}: уникальных {len(c):>9,} | сумма частот {sum(c.values()):>10,}")

    print("\n[запись результатов в хранилище]")
    mr.write_results(s3, finals, summary, engine, print)
    print(f"Время reduce: {time.perf_counter() - t0:.2f} с")
    print_memory_report()
    if not compare_with_dz3(read_top10(RESULTS_DIR / engine / "k2_pairs.csv"), digest):
        sys.exit(1)


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8", line_buffering=True)
    main()
