#!/bin/sh
# Chạy một job Spark batch một lần (driver là một Job Kubernetes), chờ xong rồi in log driver.
# Dùng (trong WSL, từ thư mục repo): sh spark/submit.sh <tên_file.py> [tham số...]
#   SPARK_DRIVER_MEMORY=1536m DRIVER_POD_LIMIT=2560Mi sh spark/submit.sh <job nặng>.py
# Airflow tạo pod driver theo cùng mẫu này.
# Tuỳ chọn (luồng tính bù): MOUNT_BUSDATA=1 gắn thư mục bus_data của bộ thu (chỉ đọc) vào /busdata; MOUNT_STATE=1 gắn ổ forwarder-state
# vào /state; SPARK_MASTER=local[2] chạy trong pod; FOLLOW=1 hiện ngay các dòng "[tiến độ] / [cảnh báo] / [xong]"
# của job (không giới hạn thời gian chờ), lỗi thì in cuối log.
set -e
APP=$1; shift
NAME="spark-$(basename "$APP" .py | tr _ -)-$(date +%s)"
MOUNTS="" VOLS=""
if [ "${MOUNT_BUSDATA:-0}" = 1 ]; then
  MOUNTS="$MOUNTS
        - {name: busdata, mountPath: /busdata, readOnly: true}"
  VOLS="$VOLS
      - {name: busdata, hostPath: {path: /bus_data, type: Directory}}"
fi
if [ "${MOUNT_STATE:-0}" = 1 ]; then
  MOUNTS="$MOUNTS
        - {name: state, mountPath: /state}"
  VOLS="$VOLS
      - {name: state, persistentVolumeClaim: {claimName: forwarder-state}}"
fi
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
        - {name: SPARK_MASTER, value: "${SPARK_MASTER:-}"}
        resources:
          requests: {cpu: 250m, memory: 1Gi}
          limits: {memory: "${DRIVER_POD_LIMIT:-1536Mi}"}   # heap driver + ~0,5–1 GiB cho JVM và Python
        volumeMounts:
        - {name: apps, mountPath: /apps}
        - {name: ivy, mountPath: /ivy}$MOUNTS
      volumes:
      - name: apps
        configMap: {name: ${APPS_CM:-spark-apps}}   # tests/ dùng bản sao đã đổi sang database thử
      - name: ivy
        persistentVolumeClaim: {claimName: spark-ivy}$VOLS
EOF
if [ "${FOLLOW:-0}" = 1 ]; then
  # chờ pod chạy (lần đầu có thể phải tải image), rồi hiện tiến độ ngay khi job in ra
  kubectl -n busdelay wait --for=jsonpath='{.status.phase}'=Running pod -l job-name="$NAME" --timeout=600s >/dev/null 2>&1 || true
  kubectl -n busdelay logs -f "job/$NAME" 2>/dev/null | grep --line-buffered -E '^\[(tiến độ|cảnh báo|xong)\]' || true
  while :; do  # luồng log có thể đứt khi job vẫn chạy: chờ tới khi job kết thúc
    S=$(kubectl -n busdelay get job "$NAME" -o jsonpath='{.status.succeeded}{.status.failed}')
    [ -n "$S" ] && break; sleep 5
  done
  [ "$(kubectl -n busdelay get job "$NAME" -o jsonpath='{.status.succeeded}')" = "1" ] && exit 0
  echo "[lỗi] Job $NAME không thành công. Cuối log:"
  kubectl -n busdelay logs "job/$NAME" | grep -v -E '^[0-9]{2}/[0-9]{2}/[0-9]{2} [0-9:]+ (INFO|WARN) ' | tail -25
  exit 1
fi
echo "Job $NAME đã tạo, chờ chạy xong..."
for _ in $(seq 1 720); do   # tối đa 60 phút (phân tích 7 năm với 1 executor mất 33 phút)
  S=$(kubectl -n busdelay get job "$NAME" -o jsonpath='{.status.succeeded}{.status.failed}')
  [ -n "$S" ] && break; sleep 5
done
# In phần do ứng dụng in ra và các lỗi; bỏ log INFO/WARN của Spark và log tải thư viện
kubectl -n busdelay logs "job/$NAME" | grep -v -E '^\s*(::|confs:|found |downloading|\[SUCCESSFUL|:: |---|\|)' \
  | grep -v -E '^[0-9]{2}/[0-9]{2}/[0-9]{2} [0-9:]+ (INFO|WARN) ' | tail -60
[ "$(kubectl -n busdelay get job "$NAME" -o jsonpath='{.status.succeeded}')" = "1" ]
