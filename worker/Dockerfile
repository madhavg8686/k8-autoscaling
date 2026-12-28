FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY init_infra.py worker.py ./

# Run as a non-root user
RUN useradd --uid 10001 --no-create-home app
USER 10001

ENV PYTHONUNBUFFERED=1

CMD ["python", "worker.py"]
