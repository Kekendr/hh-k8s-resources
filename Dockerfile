# Образ с программой расчёта пар навыков из ДЗ-3 и обёртками для запуска в Kubernetes
FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    HH_RESULTS_DIR=/tmp/results

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY src/ src/
COPY reference/ reference/

# непривилегированный пользователь, результаты пишутся только в /tmp
RUN useradd --uid 10001 --no-create-home app
USER 10001

ENTRYPOINT ["python", "src/k8s_run.py"]
