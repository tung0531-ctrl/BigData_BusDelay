#!/bin/sh
# Tạo các bucket của dự án (chạy lại nhiều lần không sao). Chạy trong WSL, từ thư mục repo: sh infra/k8s/minio-buckets.sh
#   raw: bản gốc tin nhắn (Parquet)   gtfs: các phiên bản lịch chạy   history: lịch sử bus MBTA
#   weather: thời tiết   checkpoints: tiến độ của Spark
set -e
sh infra/k8s/mc.sh mb --ignore-existing m/raw m/gtfs m/history m/weather m/checkpoints
sh infra/k8s/mc.sh ls m
