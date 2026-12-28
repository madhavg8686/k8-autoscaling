# Event-Driven Parallel ETL on Kubernetes (RabbitMQ + MinIO + Postgres + KEDA)

Demonstrates concurrent, queue-driven ETL processing on Kubernetes where each input CSV file is an independent job processed in parallel across competing worker pods, with KEDA scaling the worker Deployment up and down dynamically based on RabbitMQ queue depth.

## Architecture

```
producer.py --(CSV)--> MinIO (bucket: incoming)
            --(JSON)--> RabbitMQ (durable queue: etl.jobs)
                              |
             KEDA ScaledObject (QueueLength, 0..15 pods)
                              |
                              v
                        etl-worker pods (prefetch_count=1)
                              |
                    Extract (MinIO) -> Transform (CSV + PROCESS_SECONDS) -> Load (Postgres)
                              |
                    Ack after commit | Retry x3 -> etl.dlq
```

## Components

- `producer/producer.py`: Generates N synthetic CSV files (`--count`, `--size-kb`), uploads them to MinIO bucket `incoming`, and publishes persistent JSON job messages to durable queue `etl.jobs`.
- `worker/worker.py`: Consumes 1 message at a time (`prefetch_count=1`), downloads CSV from MinIO, cleans/normalizes rows, simulates heavy processing (`PROCESS_SECONDS`, default `15`), atomically & idempotently loads `processed_files` and `etl_records` in Postgres (`INSERT ... ON CONFLICT DO NOTHING`), and acks only after commit. Retries up to 3 times on failure before routing to `etl.dlq`, and handles `SIGTERM` gracefully by finishing the in-flight file before exiting.
- `worker/init_infra.py`: Idempotent initializer Job creating Postgres tables (`processed_files`, `etl_records`), MinIO bucket `incoming`, and RabbitMQ durable queues (`etl.jobs`, `etl.dlq`).
- `k8s/`: Plain Kubernetes YAML manifests for Namespace `etl`, ConfigMap, Secret, RabbitMQ, MinIO, Postgres, Init Job, Worker Deployment, and KEDA `TriggerAuthentication` + `ScaledObject`.

## Setup & Deployment (Docker Desktop Kubernetes)

1. Install KEDA via Helm:
   ```bash
   helm repo add kedacore https://kedacore.github.io/charts
   helm repo update
   helm install keda kedacore/keda --namespace keda --create-namespace --wait
   ```

2. Build local container images:
   ```bash
   docker build -t etl-worker:1.0.0 ./worker
   docker build -t etl-producer:1.0.0 ./producer
   ```

3. Deploy infrastructure, init job, worker, and KEDA ScaledObject:
   ```bash
   kubectl apply -f k8s/
   kubectl wait -n etl --for=condition=complete job/etl-init --timeout=180s
   ```

4. Run the producer (`--count 200 --size-kb 50`) either inside the cluster or from your host via `kubectl port-forward`:

   **Option A — In-cluster pod:**
   ```bash
   kubectl apply -f - <<EOF
   apiVersion: v1
   kind: Pod
   metadata:
     name: etl-producer-run
     namespace: etl
   spec:
     restartPolicy: Never
     containers:
       - name: producer
         image: etl-producer:1.0.0
         imagePullPolicy: IfNotPresent
         args: ["--count", "200", "--size-kb", "50"]
         envFrom:
           - configMapRef:
               name: etl-config
           - secretRef:
               name: etl-secrets
   EOF
   ```

   **Option B — From host CLI (via `kubectl port-forward`):**
   ```bash
   kubectl port-forward -n etl svc/rabbitmq 5672:5672 &
   kubectl port-forward -n etl svc/minio 9000:9000 &
   RABBITMQ_HOST=localhost RABBITMQ_PORT=5672 RABBITMQ_USER=etluser RABBITMQ_PASS=etlpass123 \
   MINIO_ENDPOINT=http://localhost:9000 MINIO_ACCESS_KEY=minioadmin MINIO_SECRET_KEY=minioadmin123 \
   python producer/producer.py --count 200 --size-kb 50
   ```

5. Watch KEDA autoscale workers in real time:
   ```bash
   kubectl get pods -n etl -w
   kubectl get hpa -n etl -w
   ```

## Tests

The worker's parsing, load and retry rules have unit tests that need no cluster:

```bash
pip install -r worker/requirements.txt pytest
pytest worker/tests
```

## Known limitations

- RabbitMQ, MinIO and Postgres use temporary storage, so restarting them loses their data.
- The credentials in `k8s/02-secret.yaml` are local demo values. Do not reuse them.
- Failed jobs are retried immediately, with no delay between attempts.
