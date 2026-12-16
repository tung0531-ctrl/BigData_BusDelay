#!/bin/bash
# Cài toàn bộ phần chạy trong WSL: k3s, helm, mật khẩu, kho dữ liệu, Kafka, Spark, Airflow, Grafana. infra/setup.ps1 gọi script này.
# Chạy lại nhiều lần không sao: cái gì có rồi thì bỏ qua hoặc cập nhật; mật khẩu và dữ liệu đã có được giữ nguyên.
# Dùng (trong WSL, quyền root, từ thư mục repo): bash infra/setup.sh <thư mục dữ liệu của bộ thu, dạng /mnt/<ổ>/bus_data>
set -eo pipefail
[ -d "${1:?thiếu thư mục dữ liệu của bộ thu}" ] || { echo "Không thấy thư mục $1"; exit 1; }
export KUBECONFIG=/etc/rancher/k3s/k3s.yaml
K3S=v1.37.3+k3s1 HELM=v4.3.3 ENV=infra/secrets.local.env
step() { echo "[$(date +%H:%M:%S)] $*"; }

ln -sfnT "$1" /bus_data

step "1/8 k3s, helm"
if ! command -v k3s >/dev/null; then
  curl -sfL --retry 5 https://get.k3s.io -o /tmp/k3s.sh
  INSTALL_K3S_VERSION=$K3S INSTALL_K3S_EXEC='--disable traefik --write-kubeconfig-mode 644' sh /tmp/k3s.sh >/dev/null
fi
command -v helm >/dev/null || curl -sfL --retry 5 "https://get.helm.sh/helm-$HELM-linux-amd64.tar.gz" | tar xz -C /usr/local/bin --strip-components=1 linux-amd64/helm
until kubectl get nodes 2>/dev/null | grep -q ' Ready'; do sleep 3; done

step "2/8 mật khẩu ($ENV)"
if [ ! -f "$ENV" ]; then
  r() { head -c 16 /dev/urandom | od -An -tx1 | tr -d ' \n'; }
  {
    echo "MINIO_ROOT_USER=busdelay"
    for k in MINIO_ROOT_PASSWORD POSTGRES_PASSWORD BUSDELAY_DB_PASSWORD AIRFLOW_DB_PASSWORD GRAFANA_ADMIN_PASSWORD GRAFANA_DB_PASSWORD \
             AIRFLOW_ADMIN_PASSWORD AIRFLOW_API_SECRET AIRFLOW_JWT_SECRET; do echo "$k=$(r)"; done
    echo "AIRFLOW_FERNET_KEY=$(head -c 32 /dev/urandom | base64 | tr '+/' '-_')"
  } > "$ENV.tmp"
  mv "$ENV.tmp" "$ENV"
fi
kubectl apply -f infra/k8s/namespace.yaml >/dev/null
sh infra/k8s/secrets.sh >/dev/null

# tải trước, để các bước sau không hết giờ chờ vì mạng chậm
step "3/8 tải image (vài GB, lâu nhất ở lần đầu)"
for i in $(grep -rhoE '(image: |IMG=)[a-z][^ ]+' infra/k8s | sed 's/.*[ =]//' | sort -u) \
         "apache/airflow:$(sed -n 's/^defaultAirflowTag: "\(.*\)"/\1/p' infra/airflow/values.yaml)"; do
  step "    $i"
  for n in 1 2 3 4 5; do k3s crictl pull "$i" >/dev/null && break; [ $n -lt 5 ] || exit 1; sleep 10; done
done

step "4/8 kho dữ liệu: MinIO, TimescaleDB"
kubectl apply -f infra/k8s/minio.yaml -f infra/k8s/timescaledb.yaml >/dev/null
kubectl -n busdelay rollout status statefulset/minio --timeout=600s >/dev/null
kubectl -n busdelay rollout status statefulset/timescaledb --timeout=600s >/dev/null
sh infra/k8s/minio-buckets.sh >/dev/null
db() { kubectl -n busdelay exec -i timescaledb-0 -- sh -c 'PGPASSWORD="$BUSDELAY_DB_PASSWORD" psql -h 127.0.0.1 -U busdelay -d busdelay -v ON_ERROR_STOP=1 -qAt "$@"' sh "$@"; }
until db -c 'select 1' >/dev/null 2>&1; do sleep 2; done   # lần đầu Postgres khởi động hai lần
sh infra/sql/apply.sh >/dev/null
sh infra/sql/grafana_role.sh >/dev/null

step "5/8 báo cáo các năm 2020 tới nay (lấy kết quả đã tính trong dữ liệu mẫu)"
if [ "$(db -c "select to_regclass('report_month') is null" </dev/null)" = t ]; then
  . demo/sample.env
  F=demo/data/$SAMPLE_FILE
  mkdir -p demo/data
  [ -f "$F" ] || curl -sfL --retry 5 -o "$F" "$SAMPLE_URL" || true
  if echo "$SAMPLE_SHA256  $F" | sha256sum -c >/dev/null 2>&1; then
    gunzip -c "$F" | awk '/^COPY public.report_route_hour_year /{p=1} /^UPDATE public.stream_progress/{p=0} p; /^COMMIT;/{p=1}' | db -1 >/dev/null
  else
    rm -f "$F"
    echo "    Không tải được dữ liệu mẫu: trang báo cáo tạm trống, chạy lại lệnh cài khi có mạng. Phần trực tiếp không bị ảnh hưởng."
  fi
fi

step "6/8 Kafka, Kafka Connect, forwarder"
kubectl apply -f infra/k8s/kafka.yaml >/dev/null
kubectl -n busdelay rollout status statefulset/kafka --timeout=600s >/dev/null
sh infra/k8s/kafka-topics.sh >/dev/null
kubectl apply -f infra/k8s/kafka-connect.yaml >/dev/null
kubectl -n busdelay rollout status deployment/connect --timeout=900s >/dev/null
sh infra/k8s/connect-register.sh >/dev/null
sh forwarder/deploy.sh >/dev/null

step "7/8 Spark, Grafana"
sh spark/deploy.sh >/dev/null
kubectl -n busdelay get deployment spark-streaming >/dev/null 2>&1 || SPARK_NEW=1
kubectl apply -f infra/k8s/spark-streaming.yaml >/dev/null
[ -z "$SPARK_NEW" ] || kubectl -n busdelay scale deployment/spark-streaming --replicas=0 >/dev/null   # "stream on" mới bật, sau khi nạp lịch chạy
sh infra/grafana/deploy.sh >/dev/null

step "8/8 Airflow"
sh infra/airflow/install.sh >/dev/null

sh infra/bus.sh apply 0 0 1 >/dev/null
step "Đã cài xong phần trong WSL."
