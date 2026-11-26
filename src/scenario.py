"""Проводит шаги задания в кластере Kubernetes и сохраняет журнал каждого шага в logs/.

Сценарий применяет манифесты из k8s/, следит за подами и печатает каждую смену их состояния
с отметкой времени, затем — итоговые статусы, события планировщика и выводы контейнеров
(полные выводы подов сохраняются в logs/pods/).

Запуск: python src/scenario.py build|cluster|oom|measure|fit|storage|parts|cpu-wait|preempt|quota
"""
import argparse
import json
import math
import re
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
LOGS, OUTPUTS = REPO / "logs", REPO / "outputs"
IMAGE = "hh-skills:1.0"
NUMBERS = {"build": "00", "cluster": "00", "oom": "01", "measure": "02", "fit": "03", "storage": "04",
           "parts": "05", "cpu-wait": "06", "preempt": "07", "quota": "08"}
T0 = time.time()


class Tee:
    """Пишет вывод одновременно в консоль и в файл журнала."""

    def __init__(self, stream, path):
        self.stream, self.file = stream, open(path, "w", encoding="utf-8")

    def write(self, s):
        self.stream.write(s)
        self.file.write(s)
        self.file.flush()
        return len(s)

    def flush(self):
        self.stream.flush()
        self.file.flush()


def el(ts=None):
    """Время от начала сценария в виде «+12.3 с»."""
    return f"+{(ts if ts is not None else time.time()) - T0:6.1f} с"


def kubectl(*args, check=True):
    """Выполняет kubectl и возвращает stdout."""
    r = subprocess.run(["kubectl", *args], capture_output=True, text=True, encoding="utf-8")
    if check and r.returncode != 0:
        raise SystemExit(f"kubectl {' '.join(args)}: {r.stderr.strip()}")
    return r.stdout


def kjson(*args):
    """Выполняет kubectl с выводом JSON."""
    return json.loads(kubectl(*args, "-o", "json"))


def show(*args, check=True):
    """Печатает команду kubectl и её вывод — как если бы её набрали вручную."""
    print(f"\n> kubectl {' '.join(a if ' ' not in a else repr(a) for a in args)}")
    r = subprocess.run(["kubectl", *args], capture_output=True, text=True, encoding="utf-8")
    out = (r.stdout + r.stderr).rstrip()
    if out:
        print(out)
    if check and r.returncode != 0:
        raise SystemExit(f"команда завершилась с кодом {r.returncode}")
    return r


def apply(fname):
    """Применяет манифест из k8s/."""
    return show("apply", "-f", f"k8s/{fname}")


def delete_jobs(ns, *names):
    """Удаляет Job прошлых запусков вместе с их подами."""
    kubectl("delete", "job", *names, "-n", ns, "--ignore-not-found", "--cascade=foreground", "--wait=true")


def ts_of(value):
    """Переводит отметку времени Kubernetes в секунды Unix."""
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp() if value else None


def pod_state(pod):
    """Возвращает (состояние, подробности) пода в удобном для журнала виде."""
    st = pod["status"]
    conds = {c["type"]: c for c in st.get("conditions", [])}
    dt = conds.get("DisruptionTarget")
    disrupted = dt and dt.get("status") == "True"
    cs = (st.get("containerStatuses") or [{}])[0]
    term = cs.get("state", {}).get("terminated")
    if pod["metadata"].get("deletionTimestamp") or (disrupted and not term):
        return "Terminating", f"{dt['reason']}: {dt.get('message', '')}" if disrupted else ""
    phase = st.get("phase", "?")
    if term:
        detail = f"{term.get('reason')}, код {term.get('exitCode')}"
        return phase, detail + (f"; {dt['reason']}" if disrupted else "")
    if phase == "Pending":
        sched = conds.get("PodScheduled")
        if sched and sched["status"] == "False":
            return "Pending", f"{sched.get('reason')}: {sched.get('message', '')}"
        waiting = cs.get("state", {}).get("waiting")
        return "Pending", waiting["reason"] if waiting else "назначен на узел"
    return phase, ""


def watch(ns, jobs, on_tick=None, timeout=600):
    """Следит за подами и Job до их завершения, печатает каждую смену состояния."""
    seen, gone, finished = {}, set(), {}
    selector = f"job-name in ({','.join(jobs)})"
    print(f"\n[наблюдение за подами: namespace {ns}, Job {', '.join(jobs)}]")
    t_end = time.time() + timeout
    while time.time() < t_end:
        pods = sorted(kjson("get", "pods", "-n", ns, "-l", selector)["items"],
                      key=lambda p: p["metadata"]["creationTimestamp"] + p["metadata"]["name"])
        names = set()
        for p in pods:
            name = p["metadata"]["name"]
            names.add(name)
            s = pod_state(p)
            if seen.get(name) != s:
                seen[name] = s
                print(f"  [{el()}] {name:<30} {s[0]:<11} {s[1]}")
        for name in set(seen) - names - gone:
            gone.add(name)
            print(f"  [{el()}] {name:<30} удалён")
        for j in kjson("get", "jobs", "-n", ns)["items"]:
            jn = j["metadata"]["name"]
            if jn not in jobs or jn in finished:
                continue
            for c in j["status"].get("conditions", []):
                if c["type"] in ("Complete", "Failed") and c["status"] == "True":
                    finished[jn] = c["type"]
                    st = j["status"]
                    print(f"  [{el()}] Job {jn}: {c['type']} ({c.get('reason', '')}); "
                          f"succeeded={st.get('succeeded', 0)} failed={st.get('failed', 0)}")
        if on_tick:
            on_tick(pods)
        if all(j in finished for j in jobs):
            return finished
        time.sleep(0.5)
    raise SystemExit("превышено время ожидания")


def show_events(ns, prefixes, reasons=None):
    """Печатает события пространства имён после начала сценария по нужным объектам."""
    print(f"\n[события Kubernetes в namespace {ns}]")
    rows = []
    for e in kjson("get", "events", "-n", ns)["items"]:
        obj = e["involvedObject"]
        if not obj["name"].startswith(prefixes) or (reasons and e["reason"] not in reasons):
            continue
        t = ts_of(e.get("eventTime") or e.get("lastTimestamp") or e.get("firstTimestamp"))
        if t is None or t < T0 - 1:
            continue
        cnt = e.get("count") or (e.get("series") or {}).get("count") or 1
        rows.append((t, f"  [{el(t)}] {e['type']:<7} {e['reason']:<20} {obj['kind']}/{obj['name']}: "
                        f"{e.get('message') or e.get('note', '')}" + (f" (x{cnt})" if cnt > 1 else "")))
    for _, line in sorted(rows):
        print(line)


def save_pod_logs(ns, selector, tag, echo=False):
    """Сохраняет выводы контейнеров в logs/pods/ и возвращает их текст."""
    (LOGS / "pods").mkdir(parents=True, exist_ok=True)
    texts = {}
    pods = kjson("get", "pods", "-n", ns, "-l", selector)["items"]
    for p in sorted(pods, key=lambda p: p["metadata"]["creationTimestamp"] + p["metadata"]["name"]):
        name = p["metadata"]["name"]
        text = kubectl("logs", "-n", ns, name, check=False)
        (LOGS / "pods" / f"{tag}_{name}.log").write_text(text, encoding="utf-8")
        texts[name] = text
        if echo:
            print(f"\n[вывод контейнера {name}]")
            print(text.rstrip() or "(пусто)")
    return texts


def peak_of(text):
    """Достаёт пик памяти (байт) из вывода пода."""
    m = re.search(r"memory\.peak\): ([\d,]+) байт", text)
    return int(m.group(1).replace(",", "")) if m else None


def node_cpu_summary():
    """Печатает ёмкость узла и сумму заявок cpu всех подов, чтобы было видно свободные ядра."""
    node = kjson("get", "nodes")["items"][0]
    alloc = node["status"]["allocatable"]
    used = 0
    for p in kjson("get", "pods", "-A", "--field-selector=status.phase!=Succeeded,status.phase!=Failed")["items"]:
        for c in p["spec"]["containers"]:
            req = c.get("resources", {}).get("requests", {}).get("cpu")
            if req:
                used += int(req[:-1]) if req.endswith("m") else int(float(req) * 1000)
    cpu = alloc["cpu"]
    total = int(cpu[:-1]) if cpu.endswith("m") else int(cpu) * 1000
    print(f"\nУзел {node['metadata']['name']}: allocatable cpu={cpu}, memory={alloc['memory']}; "
          f"уже заявлено подами: {used}m; свободно: {total - used}m")
    return total - used


def wait_table(ns, selector):
    """Печатает для каждого пода время ожидания назначения на узел."""
    print("\n[ожидание назначения на узел]")
    print(f"  {'под':<30} {'создан':>9} {'назначен':>9} {'ждал, с':>8}")
    for p in sorted(kjson("get", "pods", "-n", ns, "-l", selector)["items"],
                    key=lambda p: p["metadata"]["creationTimestamp"]):
        created = ts_of(p["metadata"]["creationTimestamp"])
        sched = next((ts_of(c["lastTransitionTime"]) for c in p["status"].get("conditions", [])
                      if c["type"] == "PodScheduled" and c["status"] == "True"), None)
        wait = f"{sched - created:.0f}" if sched else "—"
        print(f"  {p['metadata']['name']:<30} {el(created):>9} {el(sched) if sched else '—':>9} {wait:>8}")


def sc_build():
    """Собирает образ и печатает его параметры."""
    print(f"> docker build --no-cache -t {IMAGE} .")
    r = subprocess.run(["docker", "build", "--no-cache", "--progress=plain", "-t", IMAGE, "."], cwd=REPO,
                       capture_output=True, text=True, encoding="utf-8")
    print((r.stdout + r.stderr).rstrip())
    if r.returncode:
        raise SystemExit(r.returncode)
    print(f"\n> docker image ls {IMAGE}")
    print(subprocess.run(["docker", "image", "ls", IMAGE], capture_output=True, text=True,
                         encoding="utf-8").stdout.rstrip())


def sc_cluster():
    """Показывает кластер: версию, узел, системные поды, образ."""
    show("version")
    show("get", "nodes", "-o", "wide")
    node_cpu_summary()
    show("get", "storageclass")
    show("get", "pods", "-A")
    print(f"\n> docker image ls {IMAGE}")
    print(subprocess.run(["docker", "image", "ls", IMAGE], capture_output=True, text=True,
                         encoding="utf-8").stdout.rstrip())


def sc_oom():
    """Шаг 1а: расчёт с заниженным пределом памяти, ожидается OOMKilled."""
    apply("00-namespaces.yaml")
    delete_jobs("hh", "skills-oom")
    apply("10-job-oom.yaml")
    watch("hh", ["skills-oom"])
    show("get", "pods", "-n", "hh", "-l", "job-name=skills-oom", "-o",
         "custom-columns=POD:.metadata.name,PHASE:.status.phase,"
         "REASON:.status.containerStatuses[0].state.terminated.reason,"
         "EXIT:.status.containerStatuses[0].state.terminated.exitCode,"
         "MEM_REQUEST:.spec.containers[0].resources.requests.memory,"
         "MEM_LIMIT:.spec.containers[0].resources.limits.memory")
    show("get", "job", "skills-oom", "-n", "hh")
    show_events("hh", ("skills-oom",))
    save_pod_logs("hh", "job-name=skills-oom", "01", echo=True)


def sc_measure():
    """Шаг 1б: три запуска без предела памяти, пик из cgroup и предложенный предел."""
    apply("00-namespaces.yaml")
    delete_jobs("hh", "skills-measure")
    apply("11-job-measure.yaml")
    watch("hh", ["skills-measure"])
    show("get", "pods", "-n", "hh", "-l", "job-name=skills-measure")
    texts = save_pod_logs("hh", "job-name=skills-measure", "02")
    print("\n[пик памяти контейнера по запускам]")
    peaks = []
    for run, (name, text) in enumerate(texts.items(), 1):
        peak = peak_of(text)
        peaks.append(peak)
        res = re.search(r"ИТОГ: (.*)", text)
        print(f"  запуск {run}: {name:<24} пик {peak:>13,} байт = {peak / 2**20:7.1f} МиБ | {res.group(1) if res else ''}")
    mx = max(peaks)
    step = 16 * 2**20
    limit = math.ceil(mx * 1.2 / step) * step
    print(f"\n  максимальный пик: {mx:,} байт = {mx / 2**20:.1f} МиБ; разброс между запусками "
          f"{(mx - min(peaks)) / 2**20:.1f} МиБ")
    print(f"  предел = пик x 1,2 с округлением вверх до 16 МиБ = {limit // 2**20} МиБ "
          f"({limit // 2**20}Mi) — запас {(limit - mx) / 2**20:.1f} МиБ")
    first = next(iter(texts))
    print(f"\n[вывод контейнера {first} (запуск 1)]")
    print(texts[first].rstrip())


def sc_fit():
    """Шаг 1в: расчёт с подобранным пределом, сверка с ДЗ-3."""
    measured = re.search(r"\((\d+Mi)\) — запас", (LOGS / "02_measure.txt").read_text(encoding="utf-8"))
    manifest = re.search(r"memory: (\d+Mi)", (REPO / "k8s" / "12-job-fit.yaml").read_text(encoding="utf-8"))
    print(f"Предел по замеру (logs/02_measure.txt): {measured.group(1)}; в k8s/12-job-fit.yaml: {manifest.group(1)}")
    if measured.group(1) != manifest.group(1):
        raise SystemExit("Предел в манифесте не совпадает с замером — обновите k8s/12-job-fit.yaml")
    delete_jobs("hh", "skills-fit")
    apply("12-job-fit.yaml")
    watch("hh", ["skills-fit"])
    show("get", "pods", "-n", "hh", "-l", "job-name=skills-fit", "-o",
         "custom-columns=POD:.metadata.name,PHASE:.status.phase,QOS:.status.qosClass,"
         "MEM_REQUEST:.spec.containers[0].resources.requests.memory,"
         "MEM_LIMIT:.spec.containers[0].resources.limits.memory,"
         "CPU_LIMIT:.spec.containers[0].resources.limits.cpu")
    texts = save_pod_logs("hh", "job-name=skills-fit", "03", echo=True)
    for text in texts.values():
        peak = peak_of(text)
        lim = int(re.search(r"memory=(\d+) МиБ", text).group(1)) * 2**20
        print(f"\nПик {peak / 2**20:.1f} МиБ из предела {lim / 2**20:.0f} МиБ — {peak / lim:.1%} предела")


def sc_storage():
    """Шаг 2а-б: RustFS в кластере и перенос бакета с хоста."""
    apply("00-namespaces.yaml")
    apply("20-rustfs.yaml")
    show("rollout", "status", "statefulset/rustfs", "-n", "hh-storage", "--timeout=300s")
    show("get", "pods,pvc,svc", "-n", "hh-storage", "-o", "wide")
    delete_jobs("hh", "s3-migrate")
    apply("21-job-migrate.yaml")
    watch("hh", ["s3-migrate"])
    save_pod_logs("hh", "job-name=s3-migrate", "04", echo=True)
    print("\nЗанятость четырёх дисков RustFS в кластере (EC:2 — данные и чётность поровну):")
    show("exec", "-n", "hh-storage", "rustfs-0", "--", "sh", "-c", "du -sh /data/disk*")


def fetch_results(engine):
    """Скачивает итог расчёта из RustFS в кластере в outputs/ через port-forward."""
    sys.path.insert(0, str(Path(__file__).parent))
    import os
    os.environ["S3_ENDPOINT"] = "http://127.0.0.1:19000"
    from config import BUCKET, RESULTS_PREFIX, s3_client
    from dz3_ref import load_reference, read_top10

    pf = subprocess.Popen(["kubectl", "port-forward", "-n", "hh-storage", "svc/rustfs", "19000:9000"],
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        time.sleep(3)
        s3 = s3_client()
        out = OUTPUTS / engine
        out.mkdir(parents=True, exist_ok=True)
        for name in ("k1_skills.csv", "k2_pairs.csv", "summary.json"):
            s3.download_file(BUCKET, f"{RESULTS_PREFIX}/{engine}/{name}", str(out / name))
    finally:
        pf.terminate()
    top = read_top10(out / "k2_pairs.csv")
    ref, ref_sha = load_reference()
    sha = json.loads((out / "summary.json").read_text(encoding="utf-8"))["sha256"]
    lines = ["rank,skill1,skill2,count_k8s,count_dz3,match"]
    lines += [f"{i},{a[0]},{a[1]},{a[2]},{b[2]},{a == b}" for i, (a, b) in enumerate(zip(top, ref), 1)]
    (OUTPUTS / "top10_pairs_vs_dz3.csv").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"\nИтог скачан из RustFS кластера в outputs/{engine}/; таблица сверки — outputs/top10_pairs_vs_dz3.csv")
    print(f"  топ-10 совпадает: {top == ref}; sha256 совпадает: {sha == ref_sha}")


def sc_parts():
    """Шаг 2в-г: индексированный Job по 8 частям и объединение."""
    delete_jobs("hh", "skills-parts", "skills-reduce")
    apply("22-job-parts.yaml")
    watch("hh", ["skills-parts"])
    show("get", "pods", "-n", "hh", "-l", "job-name=skills-parts", "-o", "wide")
    texts = save_pod_logs("hh", "job-name=skills-parts", "05")
    print("\n[итоги частей]")
    for name, text in sorted(texts.items()):
        part = re.search(r"Часть (\d+) из \d+: байты \[([\d,]+), ([\d,]+)\)", text)
        vac = re.search(r"вакансий варианта: ([\d,]+)", text)
        sec = re.search(r"Время части: ([\d.]+)", text)
        print(f"  {name:<28} часть {part.group(1)}: байты [{part.group(2)}, {part.group(3)}) "
              f"вакансий {vac.group(1):>5} | {sec.group(1)} с | пик {peak_of(text) / 2**20:.1f} МиБ")
    apply("23-job-reduce.yaml")
    watch("hh", ["skills-reduce"])
    save_pod_logs("hh", "job-name=skills-reduce", "05", echo=True)
    fetch_results("k8s_indexed")


def sc_cpu_wait():
    """Шаг 3а: заявки на процессор больше свободных ядер — поды ждут в Pending."""
    delete_jobs("hh", "skills-cpu-wait")
    node_cpu_summary()
    apply("30-job-cpu-wait.yaml")
    state = {"max": 0}

    def tick(pods):
        pending = sum(1 for p in pods if pod_state(p)[0] == "Pending" and
                      pod_state(p)[1].startswith("Unschedulable"))
        if pending > state["max"]:
            state["max"] = pending
            print(f"  [{el()}] ждут ядер (Unschedulable): {pending}")
            if pending >= 3 and not state.get("shown"):
                state["shown"] = True
                show("get", "pods", "-n", "hh", "-l", "job-name=skills-cpu-wait", "-o", "wide")

    watch("hh", ["skills-cpu-wait"], on_tick=tick)
    show_events("hh", ("skills-cpu-wait",), reasons={"FailedScheduling", "Scheduled"})
    wait_table("hh", "job-name=skills-cpu-wait")
    save_pod_logs("hh", "job-name=skills-cpu-wait", "06")


def sc_preempt():
    """Шаг 3б: высокоприоритетный расчёт вытесняет низкоприоритетный."""
    apply("40-priorityclasses.yaml")
    show("get", "priorityclass")
    delete_jobs("hh", "skills-low", "skills-high", "skills-reduce-low", "skills-reduce-high")
    node_cpu_summary()
    apply("41-job-low.yaml")
    state, victims = {}, {}
    index_label = "batch.kubernetes.io/job-completion-index"

    def container_running(p):
        """Проверяет, что контейнер пода уже выполняет расчёт."""
        return "running" in ((p["status"].get("containerStatuses") or [{}])[0].get("state") or {})

    def tick(pods):
        for p in pods:
            name, s = p["metadata"]["name"], pod_state(p)
            if (s[0] == "Terminating" and "Preemption" in s[1]) or name in victims:
                cs = (p["status"].get("containerStatuses") or [{}])[0].get("state") or {}
                term = cs.get("terminated")
                how = (f"контейнер завершился: {term.get('reason')}, код {term.get('exitCode')}" if term
                       else "расчёт ещё шёл" if "running" in cs else "контейнер не запущен")
                victims[name] = (p["metadata"]["labels"].get(index_label), how)
        low = [p for p in pods if p["metadata"]["labels"].get("job-name") == "skills-low"
               and not p["metadata"].get("deletionTimestamp")]
        bound = [p for p in low if p["spec"].get("nodeName") and p["status"].get("phase") in ("Pending", "Running")]
        if len(bound) >= 3 and any(container_running(p) for p in bound) and not state.get("high"):
            state["high"] = True
            print(f"  [{el()}] три пода hh-low заняли по 3 ядра и считают части — запускаю срочный расчёт hh-high")
            apply("42-job-high.yaml")
        if not state.get("high") and low and all(p["status"].get("phase") == "Succeeded" for p in low) \
                and len(low) >= 4:
            raise SystemExit("hh-low завершился раньше, чем удалось запустить hh-high; повторите сценарий")

    watch("hh", ["skills-low", "skills-high"], on_tick=tick)
    show_events("hh", ("skills-low", "skills-high"), reasons={"Preempted", "FailedScheduling"})
    preempted = set(victims) | {
        e["involvedObject"]["name"] for e in kjson("get", "events", "-n", "hh")["items"]
        if e["reason"] == "Preempted" and e["involvedObject"]["name"].startswith("skills-low")
        and (ts_of(e.get("eventTime") or e.get("lastTimestamp")) or 0) >= T0 - 1}
    low = kjson("get", "job", "skills-low", "-n", "hh")["status"]
    show("get", "jobs", "-n", "hh", "skills-low", "skills-high")
    show("get", "pods", "-n", "hh", "-l", "job-name in (skills-low,skills-high)", "-o",
         "custom-columns=POD:.metadata.name,PRIORITY:.spec.priority,PHASE:.status.phase,"
         "INDEX:.metadata.labels.batch\\.kubernetes\\.io/job-completion-index")
    save_pod_logs("hh", "job-name in (skills-low,skills-high)", "07")
    apply("43-job-reduce-low-high.yaml")
    watch("hh", ["skills-reduce-low", "skills-reduce-high"])
    texts = save_pod_logs("hh", "job-name in (skills-reduce-low,skills-reduce-high)", "07")
    for name, text in sorted(texts.items()):
        res = re.search(r"ИТОГ: (.*)", text)
        print(f"  {name:<30} {res.group(1) if res else text[-300:]}")

    # кто записал каждую часть hh-low — по выводу объединения
    low_text = next((t for n, t in texts.items() if n.startswith("skills-reduce-low")), "")
    authors = dict(re.findall(r"part-(\d+)\.json\.gz: .*посчитал под (\S+)", low_text))
    print("\n[вытесненные поды hh-low и судьба их частей]")
    for name in sorted(preempted):
        idx = re.match(r"skills-low-(\d+)-", name).group(1)
        how = victims.get(name, (idx, "под удалён между опросами, состояние контейнера не застали"))[1]
        author = authors.get(f"{int(idx):02d}", "—")
        after = "часть успел сохранить сам до сигнала" if author == name else f"часть пересчитал под {author}"
        print(f"  {name:<24} часть {idx}: последнее замеченное состояние — {how}; {after}")
    print(f"  всего вытеснено подов: {len(preempted)}; Job skills-low: succeeded={low.get('succeeded', 0)}, "
          f"failed={low.get('failed', 0)} — вытеснение не засчитано как неудача (podFailurePolicy)")


def sc_quota():
    """Шаг 3в: квота пространства имён ограничивает число и ресурсы подов."""
    apply("00-namespaces.yaml")
    apply("50-quota.yaml")
    delete_jobs("hh-quota", "skills-quota")
    kubectl("delete", "pod", "skills-too-big", "-n", "hh-quota", "--ignore-not-found")
    show("describe", "resourcequota", "hh-quota", "-n", "hh-quota")
    print("\nПод, который больше всей квоты:")
    apply_res = show("apply", "-f", "k8s/52-pod-too-big.yaml", check=False)
    print(f"(код завершения kubectl: {apply_res.returncode})")
    apply("51-job-quota.yaml")
    state = {"used": None}

    def tick(pods):
        q = kjson("get", "resourcequota", "hh-quota", "-n", "hh-quota")["status"].get("used", {})
        used = f"pods={q.get('pods')} requests.cpu={q.get('requests.cpu')} limits.memory={q.get('limits.memory')}"
        if used != state["used"]:
            state["used"] = used
            print(f"  [{el()}] квота занята: {used}")

    watch("hh-quota", ["skills-quota"], on_tick=tick)
    show_events("hh-quota", ("skills-quota",), reasons={"FailedCreate", "SuccessfulCreate"})
    show("describe", "resourcequota", "hh-quota", "-n", "hh-quota")
    save_pod_logs("hh-quota", "job-name=skills-quota", "08")


SCENARIOS = {"build": sc_build, "cluster": sc_cluster, "oom": sc_oom, "measure": sc_measure,
             "fit": sc_fit, "storage": sc_storage, "parts": sc_parts, "cpu-wait": sc_cpu_wait,
             "preempt": sc_preempt, "quota": sc_quota}


def main():
    """Запускает выбранный сценарий с записью журнала."""
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("scenario", choices=SCENARIOS)
    args = ap.parse_args()
    LOGS.mkdir(exist_ok=True)
    name = f"{NUMBERS[args.scenario]}_{args.scenario.replace('-', '_')}"
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stdout = Tee(sys.stdout, LOGS / f"{name}.txt")
    print(f"Сценарий {args.scenario} | {datetime.now().strftime('%Y-%m-%d %H:%M:%S')} | журнал logs/{name}.txt")
    import os
    os.chdir(REPO)
    SCENARIOS[args.scenario]()
    print(f"\nСценарий завершён за {time.time() - T0:.1f} с")


if __name__ == "__main__":
    main()
