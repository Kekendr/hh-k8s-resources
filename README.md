# Расчёт пар навыков в Kubernetes: ресурсы, планирование, приоритеты и квоты

Домашнее задание №5 по курсу инженерии данных.
Автор: Шайкин Андрей Сергеевич, ИСУ 468044, группа ИИИ-3-ИнжДан-1-3.
Вариант 2 — «Программист, разработчик на Python».

Программа расчёта пар навыков взята из ДЗ-3 ([hh-skills-mapreduce](https://github.com/Kekendr/hh-skills-mapreduce)):
`src/mapreduce.py`, `src/config.py`, `src/upload.py` скопированы без изменений. Описание решения,
результаты и ответы на вопросы — в отчёте [`report/Шайкин_дз5.pdf`](report/Шайкин_дз5.pdf).
Здесь — как запустить.

## Состав

| Путь | Что это |
|---|---|
| `Dockerfile` | образ `hh-skills:1.0`: Python 3.11, boto3, код ДЗ-3 и обёртки для Kubernetes |
| `src/k8s_run.py` | расчёт ДЗ-3 целиком в одном поде; печатает заявки, пределы и пик памяти из cgroup |
| `src/k8s_part.py` | одна часть файла в индексированном Job (номер из `JOB_COMPLETION_INDEX`) |
| `src/k8s_reduce.py` | объединение частей и сверка топ-10 пар и sha256 с ДЗ-3 |
| `src/podinfo.py`, `src/dz3_ref.py` | ресурсы пода из cgroup, сверка с эталоном ДЗ-3 |
| `src/migrate.py` | перенос бакета из RustFS на хосте в RustFS внутри кластера |
| `src/scenario.py` | проведение шагов в кластере с записью журналов в `logs/` |
| `k8s/` | манифесты: пространства имён, Job, RustFS, классы приоритета, квота |
| `reference/` | эталон ДЗ-3: топ-10 пар и `summary.json` с sha256 |
| `logs/` | журналы запусков; `logs/pods/` — полные выводы контейнеров |
| `outputs/` | итог расчёта по частям из RustFS кластера и сверка топ-10 с ДЗ-3 |
| `report/` | отчёт в PDF |

## Запуск

Стенд: Windows 10, Docker Desktop 4.54 с включённым Kubernetes v1.34 (kubeadm, один узел,
12 ядер), Python 3.11, файл `it_vacancies_2024.csv` (ДЗ-2, ДЗ-3).

1. RustFS на хосте, как в ДЗ-2 (из папки с `rustfs.exe`):

```powershell
$env:RUSTFS_ACCESS_KEY='rustfsadmin'; $env:RUSTFS_SECRET_KEY='rustfsadmin'; $env:RUSTFS_UNSAFE_BYPASS_DISK_CHECK='true'
.\rustfs.exe server --address 127.0.0.1:9000 --console-enable --console-address 127.0.0.1:9001 D:\rustfs\data1 D:\rustfs\data2 D:\rustfs\data3 D:\rustfs\data4
```

2. Загрузка CSV в RustFS на хосте (из папки репозитория):

```powershell
pip install -r requirements.txt
$env:HH_RESULTS_DIR='.'; python src/upload.py путь\к\it_vacancies_2024.csv
```

`HH_RESULTS_DIR='.'` направляет журнал загрузки в `logs/upload.txt`.

3. Образ и шаги в кластере (из папки репозитория):

```powershell
python src/scenario.py build      # docker build --no-cache -t hh-skills:1.0 .
python src/scenario.py cluster    # узел, системные поды, образ
python src/scenario.py oom        # шаг 1а: предел 256Mi, OOMKilled
python src/scenario.py measure    # шаг 1б: 3 запуска без предела, пик памяти
python src/scenario.py fit        # шаг 1в: предел по пику, сверка с ДЗ-3
python src/scenario.py storage    # шаг 2а-б: RustFS в кластере, перенос бакета
python src/scenario.py parts      # шаг 2в-г: 8 частей файла, объединение, сверка с ДЗ-3
python src/scenario.py cpu-wait   # шаг 3а: Pending из-за нехватки процессора
python src/scenario.py preempt    # шаг 3б: вытеснение hh-low задачей hh-high
python src/scenario.py quota      # шаг 3в: квота пространства имён
```

Предел памяти в `k8s/12-job-fit.yaml` вписывается по результату `measure`: максимальный пик
трёх запусков × 1,2 с округлением вверх до 16 МиБ. Шаг `fit` сверяет его с журналом замера
и не запускается при расхождении.

Под в Docker Desktop видит RustFS на хосте как `host.docker.internal:9000`, RustFS в кластере —
как `rustfs.hh-storage.svc.cluster.local:9000`. Образ берётся из локального хранилища Docker
(`imagePullPolicy: Never`), registry не нужен.

Удаление всего, что создано в кластере:

```powershell
kubectl delete namespace hh hh-storage hh-quota
kubectl delete priorityclass hh-low hh-high hh-storage
```
