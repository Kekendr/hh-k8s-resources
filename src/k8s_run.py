"""Запускает расчёт пар навыков из ДЗ-3 (mapreduce.py) внутри пода и отчитывается о ресурсах.

До расчёта печатает заявки и пределы контейнера, после — пик памяти из cgroup и сверку
топ-10 пар и sha256 с ДЗ-3. Если контейнер убит по памяти, до отчёта дело не доходит:
причину OOMKilled показывает статус пода.

Запуск (в поде): python src/k8s_run.py --engine-name k8s_single --workers 2
"""
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

from config import RESULTS_DIR
from dz3_ref import compare_with_dz3, read_top10
from podinfo import print_memory_report, print_pod_header


def main():
    """Выполняет mapreduce.py с переданными аргументами и печатает отчёт о ресурсах."""
    args = sys.argv[1:]
    engine = args[args.index("--engine-name") + 1] if "--engine-name" in args else "mapreduce"
    print_pod_header()
    print(f"Команда: python src/mapreduce.py {' '.join(args)}\n", flush=True)

    t0 = time.perf_counter()
    child = subprocess.Popen([sys.executable, str(Path(__file__).with_name("mapreduce.py")), *args])

    def on_sigterm(signum, frame):
        """Передаёт SIGTERM расчёту: процесс с PID 1 без обработчика сигнал игнорирует."""
        print("Получен SIGTERM: расчёт прерван", flush=True)
        child.terminate()
        os._exit(143)

    signal.signal(signal.SIGTERM, on_sigterm)
    rc = child.wait()
    print(f"\n[ресурсы пода]\nКод завершения расчёта: {rc}; время в контейнере: "
          f"{time.perf_counter() - t0:.1f} с")
    print_memory_report()
    if rc != 0:
        sys.exit(rc)

    out = RESULTS_DIR / engine
    sha = json.loads((out / "summary.json").read_text(encoding="utf-8"))["sha256"]
    if not compare_with_dz3(read_top10(out / "k2_pairs.csv"), sha):
        sys.exit(1)


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8", line_buffering=True)
    main()
