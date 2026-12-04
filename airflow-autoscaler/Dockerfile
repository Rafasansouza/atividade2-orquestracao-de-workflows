# Imagem do autoscaler: um Python enxuto com o cliente do Docker (para criar e
# remover replicas), o cliente do Redis (para medir a fila) e o Celery (para
# inspecionar os workers e pedir o warm shutdown).
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1

RUN pip install --no-cache-dir \
      "docker>=7,<8" \
      "redis>=5,<7" \
      "celery>=5.4,<6" \
      "packaging>=24"

WORKDIR /app
COPY autoscaler.py .

CMD ["python", "autoscaler.py"]
