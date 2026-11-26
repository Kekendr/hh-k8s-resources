"""Сверка результата в Kubernetes с итогами ДЗ-3: топ-10 пар навыков и sha256 всех счётчиков.

Эталон лежит в reference/: первые 10 строк k2_pairs.csv и summary.json финального запуска ДЗ-3.

Запуск: импортируется из k8s_run.py и k8s_reduce.py
"""
import csv
import json
from pathlib import Path

REF_DIR = Path(__file__).resolve().parent.parent / "reference"


def load_reference():
    """Возвращает топ-10 пар и sha256 из ДЗ-3."""
    with open(REF_DIR / "dz3_top10_pairs.csv", encoding="utf-8") as f:
        top = [(r["skill1"], r["skill2"], int(r["count"])) for r in csv.DictReader(f)]
    summary = json.loads((REF_DIR / "dz3_summary.json").read_text(encoding="utf-8"))
    return top, summary["sha256"]


def read_top10(pairs_csv):
    """Читает первые 10 строк файла пар, отсортированного по убыванию частоты."""
    with open(pairs_csv, encoding="utf-8") as f:
        rows = csv.DictReader(f)
        return [(r["skill1"], r["skill2"], int(r["count"])) for _, r in zip(range(10), rows)]


def compare_with_dz3(top10, sha256, log=print):
    """Печатает топ-10 рядом с эталоном ДЗ-3 и возвращает True при полном совпадении."""
    ref_top, ref_sha = load_reference()
    log("\nСверка с ДЗ-3 (топ-10 пар навыков):")
    log(f"  {'№':>2}  {'пара навыков':<32} {'k8s':>6} {'ДЗ-3':>6}  совпадает")
    ok_rows = 0
    for i, (got, ref) in enumerate(zip(top10, ref_top), 1):
        same = got == ref
        ok_rows += same
        log(f"  {i:>2}  {got[0] + ' + ' + got[1]:<32} {got[2]:>6} {ref[2]:>6}  {'да' if same else 'НЕТ'}")
    log(f"  совпало строк: {ok_rows} из {len(ref_top)}")
    log(f"  sha256 k8s : {sha256}")
    log(f"  sha256 ДЗ-3: {ref_sha}")
    ok = ok_rows == len(ref_top) == len(top10) and sha256 == ref_sha
    log(f"  ИТОГ: {'топ-10 и sha256 совпадают с ДЗ-3' if ok else 'РАСХОЖДЕНИЕ с ДЗ-3'}")
    return ok
