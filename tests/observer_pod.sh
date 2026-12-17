#!/bin/sh
# Tạo pod chạy tests/kafka_observer.py trong cụm. Dùng: sh tests/observer_pod.sh <tên> [tham số của kafka_observer.py...]
# Biến NODE=<tên máy>: đặt pod lên đúng máy đó (máy không bị gây lỗi).
set -e
NAME=$1; shift
kubectl -n busdelay create configmap observer-code --from-file=tests/kafka_observer.py --dry-run=client -o yaml | kubectl apply -f - >/dev/null
kubectl -n busdelay delete pod "$NAME" --ignore-not-found >/dev/null
ARGS=$(printf '"python","-u","/code/kafka_observer.py"'; for a in "$@"; do printf ',"%s"' "$a"; done)
kubectl apply -f - >/dev/null <<EOF
apiVersion: v1
kind: Pod
metadata: {name: $NAME, namespace: busdelay, labels: {app: observer}}
spec:
  restartPolicy: Never
  ${NODE:+nodeName: $NODE}
  initContainers:
  - name: deps
    image: python:3.13-slim
    command: [pip, install, --quiet, --no-cache-dir, --target, /deps, confluent-kafka==2.16.2]
    volumeMounts: [{name: deps, mountPath: /deps}]
  containers:
  - name: observer
    image: python:3.13-slim
    command: [$ARGS]
    env: [{name: PYTHONPATH, value: /deps}]
    volumeMounts: [{name: code, mountPath: /code}, {name: deps, mountPath: /deps}]
  volumes:
  - {name: code, configMap: {name: observer-code}}
  - {name: deps, emptyDir: {}}
EOF
kubectl -n busdelay wait --for=condition=Ready "pod/$NAME" --timeout=300s >/dev/null
