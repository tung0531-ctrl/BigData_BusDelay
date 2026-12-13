# Hạ tầng: WSL2 + k3s (không Docker)

Cụm Kubernetes một node chạy trong WSL2 trên laptop Windows. Mọi dữ liệu nằm trên ổ D.

## Dựng lại từ đầu

1. Cài WSL2 (PowerShell **Run as administrator**, rồi khởi động lại máy):
   ```powershell
   wsl --install --no-distribution
   ```
2. Giới hạn RAM và đặt swap trên ổ D: chép [wslconfig](wslconfig) thành `%USERPROFILE%\.wslconfig`.
3. Cài Ubuntu 24.04 lên ổ D:
   ```powershell
   wsl --install Ubuntu-24.04 --location D:\WSL\Ubuntu-24.04 --no-launch --web-download
   ```
4. Cài k3s (tắt Traefik để tiết kiệm RAM; kubeconfig đọc được không cần sudo):
   ```powershell
   wsl -d Ubuntu-24.04 -u root -- bash -lc "curl -sfL https://get.k3s.io -o /tmp/k3s.sh && INSTALL_K3S_EXEC='--disable traefik --write-kubeconfig-mode 644' sh /tmp/k3s.sh"
   ```
5. Kiểm tra:
   ```powershell
   wsl -d Ubuntu-24.04 -u root -- kubectl get nodes
   ```

## Thông số đã đo (13/12/2026)

- Ubuntu 24.04.5, kernel WSL 6.18, k3s v1.37.3, containerd 2.3.7.
- WSL2 thấy 9,7 GB RAM, swap 8 GB (`D:\WSL\swap.vhdx`).
- Cụm đứng yên: ~1,2 GB RAM trong Linux, CPU ~1%; Windows thấy tiến trình `vmmemWSL` ~2,9 GB (gồm bộ nhớ đệm).
- Đã chạy thử: pod có ổ dữ liệu `local-path`, DNS trong cụm, truy cập Internet từ pod.

## Dùng hằng ngày

WSL2 tự tắt khi không còn cửa sổ hay lệnh nào dùng nó, kéo theo k3s dừng (dữ liệu trong cụm vẫn còn). Trong lúc làm việc với cụm, giữ mở một cửa sổ `wsl -d Ubuntu-24.04`.

```powershell
wsl -d Ubuntu-24.04 -u root -- kubectl get pods -A   # xem cụm
wsl --shutdown                                         # tắt hẳn WSL2, trả RAM cho Windows
```

Gỡ k3s: `wsl -d Ubuntu-24.04 -u root -- /usr/local/bin/k3s-uninstall.sh`.
