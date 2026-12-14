#!/bin/sh
# Chạy một ứng dụng PySpark trên k3s. Driver là pod đang chạy script này (client mode), executor do Spark tạo.
# Dùng (trong pod driver): sh /apps/run.sh /apps/<file>.py [tham số...]
# Biến môi trường: POD_IP, POD_NAME (downward API), SPARK_IMAGE, SPARK_EXECUTORS (mặc định 1),
# SPARK_DRIVER_MEMORY (heap của driver, mặc định 1g; giới hạn RAM của pod phải lớn hơn ~1 GiB), MinIO/PostgreSQL từ Secret,
# SPARK_EXTRA_CONF (thêm --conf tùy ý, ví dụ khi gỡ lỗi), SPARK_MASTER (vd local[2]: chạy hết trong pod driver,
# dùng khi job đọc file gắn vào pod mà executor không thấy, như luồng tính bù).
set -e
APP=$1; shift
exec /opt/spark/bin/spark-submit \
  --master "${SPARK_MASTER:-k8s://https://kubernetes.default.svc:443}" --deploy-mode client \
  --name "$(basename "$APP" .py | tr _ -)" \
  --driver-memory "${SPARK_DRIVER_MEMORY:-1g}" \
  --conf spark.kubernetes.namespace=busdelay \
  --conf spark.kubernetes.container.image="$SPARK_IMAGE" \
  --conf spark.kubernetes.authenticate.driver.serviceAccountName=spark \
  --conf spark.kubernetes.driver.pod.name="$POD_NAME" \
  --conf spark.driver.host="$POD_IP" \
  --conf spark.driver.port=7078 --conf spark.blockManager.port=7079 \
  --conf spark.executor.instances="${SPARK_EXECUTORS:-1}" \
  --conf spark.executor.cores=1 --conf spark.executor.memory=1g \
  --conf spark.executor.memoryOverhead=512m \
  --conf spark.kubernetes.executor.request.cores=250m \
  --conf spark.kubernetes.executor.secretKeyRef.AWS_ACCESS_KEY_ID=minio-root:MINIO_ROOT_USER \
  --conf spark.kubernetes.executor.secretKeyRef.AWS_SECRET_ACCESS_KEY=minio-root:MINIO_ROOT_PASSWORD \
  --conf spark.jars.ivy=/ivy \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0,org.apache.hadoop:hadoop-aws:3.5.0,org.postgresql:postgresql:42.7.15 \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio.busdelay.svc:9000 \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
  --conf spark.sql.session.timeZone=UTC \
  $SPARK_EXTRA_CONF \
  "$APP" "$@"
