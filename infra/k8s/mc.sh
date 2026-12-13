#!/bin/sh
# Chạy một lệnh mc (MinIO client) trong cụm và in kết quả. Image Chainguard không có shell nên chạy bằng Job.
# Dùng (trong WSL, từ thư mục repo):  sh infra/k8s/mc.sh ls m     |   sh infra/k8s/mc.sh mb --ignore-existing m/raw
# Alias "m" trỏ tới MinIO trong cụm, mật khẩu lấy từ Secret minio-root.
set -e
IMG=cgr.dev/chainguard/minio-client@sha256:968e5d0384070b670a1042207aed7f86eece5fb9e0f7cb5cfa81c9decb6b60e3
NAME="mc-$(date +%s%N | tail -c 7)"
ARGS=$(printf '"--config-dir","/tmp/mc"'; for a in "$@"; do printf ',"%s"' "$a"; done)
kubectl -n busdelay apply -f - >/dev/null <<EOF
apiVersion: batch/v1
kind: Job
metadata: {name: $NAME, namespace: busdelay}
spec:
  backoffLimit: 0
  template:
    spec:
      restartPolicy: Never
      containers:
      - name: mc
        image: $IMG
        args: [$ARGS]
        envFrom: [{secretRef: {name: minio-root}}]
        env: [{name: MC_HOST_m, value: "http://\$(MINIO_ROOT_USER):\$(MINIO_ROOT_PASSWORD)@minio.busdelay.svc:9000"}]
EOF
OK=""
for _ in $(seq 1 120); do   # chờ tối đa ~2 phút đến khi Job thành công hoặc thất bại
  OK=$(kubectl -n busdelay get job "$NAME" -o jsonpath='{.status.succeeded}')
  FAIL=$(kubectl -n busdelay get job "$NAME" -o jsonpath='{.status.failed}')
  [ -n "$OK$FAIL" ] && break
  sleep 1
done
kubectl -n busdelay logs "job/$NAME"
kubectl -n busdelay delete job "$NAME" --wait=false >/dev/null
[ "$OK" = "1" ]
