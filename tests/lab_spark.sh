#!/bin/sh
# Spark trên cụm 3 máy ảo: driver ở n1, executor trải trên n2, n3. Chạy trên n1. Dùng: sh tests/lab_spark.sh <tên> <số executor>
# Job đếm trên dữ liệu sinh ra có đáp số biết trước, để kiểm tra kết quả còn đúng khi mất một máy giữa chừng.
set -e
NAME=$1 EX=$2; K="kubectl -n busdelay"
kubectl get sa -n busdelay spark >/dev/null 2>&1 || { $K create sa spark; $K create rolebinding spark --clusterrole=edit --serviceaccount=busdelay:spark; }
cat > /tmp/job.py <<'P'
import sys, time
from pyspark.sql import SparkSession, functions as F
s = SparkSession.builder.getOrCreate()
want = int(sys.argv[1])
while s.sparkContext._jsc.sc().getExecutorMemoryStatus().size() - 1 < want: time.sleep(1)
hosts = sorted(str(x.host()) for x in s.sparkContext._jsc.sc().statusTracker().getExecutorInfos())
N = 240_000_000
t = time.time(); print("BAT_DAU", hosts, flush=True)
r = (s.range(0, N, 1, 48).select((F.col("id") % 1000).alias("k"), F.col("id"), F.sha2(F.col("id").cast("string"), 256).alias("h"))
     .groupBy("k").agg(F.count("*").alias("n"), F.sum("id").alias("t"), F.max("h").alias("h")).agg(F.sum("n"), F.sum("t"), F.count("*"), F.max("h")).first())
print("KETQUA", f"executor={want} giay={time.time() - t:.0f} so_dong={r[0]} dung={r[0] == N and r[1] == N * (N - 1) // 2 and r[2] == 1000}", flush=True)
s.stop()
P
$K create configmap labjob --from-file=/tmp/job.py --dry-run=client -o yaml | kubectl apply -f - >/dev/null
$K delete pod "$NAME" --ignore-not-found >/dev/null
kubectl apply -f - >/dev/null <<EOF
apiVersion: v1
kind: Pod
metadata: {name: $NAME, namespace: busdelay}
spec:
  serviceAccountName: spark
  restartPolicy: Never
  nodeName: n1
  containers:
  - name: driver
    image: spark:4.3.0-scala2.13-java17-python3-ubuntu
    command: [sh, -c]
    args:
    - exec /opt/spark/bin/spark-submit --master k8s://https://kubernetes.default.svc:443 --deploy-mode client --driver-memory 768m
      --conf spark.kubernetes.namespace=busdelay --conf spark.kubernetes.container.image=spark:4.3.0-scala2.13-java17-python3-ubuntu
      --conf spark.kubernetes.authenticate.driver.serviceAccountName=spark --conf spark.kubernetes.driver.pod.name=$NAME
      --conf spark.driver.host=\$POD_IP --conf spark.driver.port=7078 --conf spark.blockManager.port=7079
      --conf spark.executor.instances=$EX --conf spark.executor.cores=1 --conf spark.executor.memory=768m --conf spark.executor.memoryOverhead=384m
      --conf spark.kubernetes.executor.request.cores=800m --conf spark.kubernetes.executor.node.selector.lab=worker
      --conf spark.network.timeout=60s --conf spark.executor.heartbeatInterval=5s /job/job.py $EX
    env: [{name: POD_IP, valueFrom: {fieldRef: {fieldPath: status.podIP}}}]
    volumeMounts: [{name: j, mountPath: /job}]
  volumes: [{name: j, configMap: {name: labjob}}]
EOF
