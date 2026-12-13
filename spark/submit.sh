#!/bin/sh
# Chạy một job Spark batch một lần (driver là một Job Kubernetes), chờ xong rồi in log driver.
# Dùng (trong WSL, từ thư mục repo): sh spark/submit.sh <tên_file.py> [tham số...]
#   SPARK_EXECUTORS=2 sh spark/submit.sh smoke.py
#   SPARK_DRIVER_MEMORY=1536m DRIVER_POD_LIMIT=2560Mi sh spark/submit.sh <job nặng>.py
# Airflow sau này tạo pod driver theo cùng mẫu này.
set -e
APP=$1; shift
NAME="spark-$(basename "$APP" .py | tr _ -)-$(date +%s)"
ARGS=$(printf '"/apps/run.sh","/apps/%s"' "$APP"; for a in "$@"; do printf ',"%s"' "$a"; done)
kubectl -n busdelay apply -f - >/dev/null <<EOF
apiVersion: batch/v1
kind: Job
metadata: {name: $NAME, namespace: busdelay, labels: {app: spark-batch}}
spec:
  backoffLimit: 0
  ttlSecondsAfterFinished: 3600
  template:
    metadata: {labels: {app: spark-batch}}
    spec:
      serviceAccountName: spark
      restartPolicy: Never
      containers:
      - name: driver
        image: spark:4.3.0-scala2.13-java17-python3-ubuntu
        command: [sh]
        args: [$ARGS]
        env:
        - {name: SPARK_IMAGE, value: spark:4.3.0-scala2.13-java17-python3-ubuntu}
        - {name: SPARK_EXECUTORS, value: "${SPARK_EXECUTORS:-1}"}
        - {name: SPARK_EXTRA_CONF, value: "${SPARK_EXTRA_CONF:-}"}
        - {name: PYTHONUNBUFFERED, value: "1"}
        - name: POD_IP
          valueFrom: {fieldRef: {fieldPath: status.podIP}}
        - name: POD_NAME
          valueFrom: {fieldRef: {fieldPath: metadata.name}}
        - name: AWS_ACCESS_KEY_ID
          valueFrom: {secretKeyRef: {name: minio-root, key: MINIO_ROOT_USER}}
        - name: AWS_SECRET_ACCESS_KEY
          valueFrom: {secretKeyRef: {name: minio-root, key: MINIO_ROOT_PASSWORD}}
        - name: PGPASSWORD
          valueFrom: {secretKeyRef: {name: timescaledb, key: BUSDELAY_DB_PASSWORD}}
        - {name: SPARK_DRIVER_MEMORY, value: "${SPARK_DRIVER_MEMORY:-1g}"}
        resources:
          requests: {cpu: 250m, memory: 1Gi}
          limits: {memory: "${DRIVER_POD_LIMIT:-1536Mi}"}   # heap driver + ~0,5–1 GiB cho JVM và Python
        volumeMounts:
        - {name: apps, mountPath: /apps}
        - {name: ivy, mountPath: /ivy}
      volumes:
      - name: apps
        configMap: {name: spark-apps}
      - name: ivy
        persistentVolumeClaim: {claimName: spark-ivy}
EOF
echo "Job $NAME đã tạo, chờ chạy xong..."
for _ in $(seq 1 360); do
  S=$(kubectl -n busdelay get job "$NAME" -o jsonpath='{.status.succeeded}{.status.failed}')
  [ -n "$S" ] && break; sleep 5
done
# In phần do ứng dụng in ra và các lỗi; bỏ log INFO/WARN của Spark và log tải thư viện
kubectl -n busdelay logs "job/$NAME" | grep -v -E '^\s*(::|confs:|found |downloading|\[SUCCESSFUL|:: |---|\|)' \
  | grep -v -E '^[0-9]{2}/[0-9]{2}/[0-9]{2} [0-9:]+ (INFO|WARN) ' | tail -60
[ "$(kubectl -n busdelay get job "$NAME" -o jsonpath='{.status.succeeded}')" = "1" ]
