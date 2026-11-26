"""Переносит бакет hh-lake из RustFS на хосте (ДЗ-2) в RustFS внутри кластера.

Каждый объект читается потоком из источника и записывается в приёмник multipart-загрузкой;
по ходу считается sha256, для исходного CSV он сверяется с хешем из метаданных загрузки ДЗ-3.

Запуск (в поде): python src/migrate.py
"""
import hashlib
import os
import sys
import time

from boto3.s3.transfer import TransferConfig
from botocore.exceptions import ClientError

import config
from config import BUCKET, S3_ENDPOINT, s3_client
from podinfo import print_memory_report, print_pod_header


class HashingReader:
    """Обёртка над потоком тела объекта, которая считает sha256 прочитанных байт."""

    def __init__(self, body):
        self.body, self.sha, self.size = body, hashlib.sha256(), 0

    def read(self, n=-1):
        chunk = self.body.read(n)
        self.sha.update(chunk)
        self.size += len(chunk)
        return chunk


def source_client(endpoint):
    """Создаёт S3-клиент к источнику с теми же настройками, что s3_client из ДЗ-3."""
    saved = config.S3_ENDPOINT
    config.S3_ENDPOINT = endpoint
    try:
        return s3_client()
    finally:
        config.S3_ENDPOINT = saved


def main():
    """Создаёт бакет в кластере и копирует в него все объекты источника."""
    src_endpoint = os.environ["SRC_S3_ENDPOINT"]
    src, dst = source_client(src_endpoint), s3_client()
    print_pod_header()
    print(f"Источник: {src_endpoint} | приёмник: {S3_ENDPOINT} | бакет: {BUCKET}")
    try:
        dst.head_bucket(Bucket=BUCKET)
        print(f"Бакет {BUCKET} в кластере уже существует")
    except ClientError:
        dst.create_bucket(Bucket=BUCKET)
        print(f"Бакет {BUCKET} в кластере создан")

    cfg = TransferConfig(multipart_threshold=64 << 20, multipart_chunksize=64 << 20, max_concurrency=2)
    ok_all = True
    t_all = time.perf_counter()
    for obj in src.list_objects_v2(Bucket=BUCKET).get("Contents", []):
        key = obj["Key"]
        t0 = time.perf_counter()
        got = src.get_object(Bucket=BUCKET, Key=key)
        meta = got.get("Metadata", {})
        reader = HashingReader(got["Body"])
        dst.upload_fileobj(reader, BUCKET, key, Config=cfg,
                           ExtraArgs={"Metadata": meta, "ContentType": got.get("ContentType", "binary/octet-stream")})
        head = dst.head_object(Bucket=BUCKET, Key=key)
        digest = reader.sha.hexdigest()
        ok = head["ContentLength"] == obj["Size"] == reader.size and meta.get("sha256", digest) == digest
        ok_all &= ok
        dt = time.perf_counter() - t0
        print(f"  {key}: {reader.size:,} байт за {dt:.1f} с ({reader.size / dt / 2**20:.1f} MiB/с), "
              f"sha256={digest[:16]}..., размер и хеш совпадают: {ok}")
    print(f"Перенос занял {time.perf_counter() - t_all:.1f} с")

    print(f"\nСодержимое бакета {BUCKET} в кластере:")
    for obj in dst.list_objects_v2(Bucket=BUCKET).get("Contents", []):
        print(f"  {obj['Size']:>14,}  {obj['Key']}")
    print_memory_report()
    if not ok_all:
        sys.exit(1)


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8", line_buffering=True)
    main()
