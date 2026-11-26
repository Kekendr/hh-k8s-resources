"""Сведения о поде и ресурсах контейнера из cgroup v2 и переменных окружения.

Kubernetes передаёт в контейнер заявки и пределы через Downward API (переменные REQ_*, LIM_*),
а ядро применяет пределы через cgroup: memory.max и cpu.max. Пик памяти memory.peak — максимум
за всё время жизни контейнера с учётом всех его процессов, именно с ним сравнивается предел.

Запуск: импортируется из k8s_run.py, k8s_part.py и k8s_reduce.py
"""
import os
from pathlib import Path

CGROUP = Path("/sys/fs/cgroup")


def read_cgroup(name):
    """Читает файл cgroup контейнера, при отсутствии возвращает None."""
    try:
        return (CGROUP / name).read_text().strip()
    except OSError:
        return None


def mib(value):
    """Переводит байты в МиБ для печати."""
    return f"{int(value) / 2**20:,.1f} МиБ"


def fmt_bytes(value):
    """Печатает значение cgroup в байтах или «без предела»."""
    if value is None:
        return "нет данных"
    if value == "max":
        return "без предела (max)"
    return f"{int(value):,} байт = {mib(value)}"


def fmt_cpu(value):
    """Переводит cpu.max («квота период») в число ядер."""
    if value is None:
        return "нет данных"
    quota, period = value.split()
    if quota == "max":
        return "без предела (max)"
    return f"{int(quota) / int(period):g} ядра ({value})"


def print_pod_header(log=print):
    """Печатает имя пода, узел, заявки и пределы, которые видит контейнер."""
    env = os.environ
    log(f"Под: {env.get('POD_NAME', env.get('HOSTNAME', '?'))} | узел: {env.get('NODE_NAME', '?')} | "
        f"namespace: {env.get('POD_NAMESPACE', '?')}")
    log(f"Заявки (requests): cpu={env.get('REQ_CPU_MILLI', '?')}m, "
        f"memory={env.get('REQ_MEM_MIB', '?')} МиБ | пределы (limits): "
        f"cpu={env['LIM_CPU_MILLI'] + 'm' if 'LIM_CPU_MILLI' in env else 'не задан'}, "
        f"memory={env['LIM_MEM_MIB'] + ' МиБ' if 'LIM_MEM_MIB' in env else 'не задан'}")
    log(f"cgroup контейнера: memory.max = {fmt_bytes(read_cgroup('memory.max'))}; "
        f"cpu.max = {fmt_cpu(read_cgroup('cpu.max'))}")


def print_memory_report(log=print):
    """Печатает пик памяти контейнера и счётчики OOM из memory.events."""
    peak = read_cgroup("memory.peak")
    log(f"Пик памяти контейнера (memory.peak): {fmt_bytes(peak)}")
    events = read_cgroup("memory.events") or ""
    ev = dict(line.split() for line in events.splitlines() if line)
    log(f"memory.events: high={ev.get('high', '?')} max={ev.get('max', '?')} "
        f"oom={ev.get('oom', '?')} oom_kill={ev.get('oom_kill', '?')}")
    return int(peak) if peak and peak.isdigit() else None
