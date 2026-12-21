# Local Kubernetes overlay (`payment-platform`)

Overlay này dùng phương án **1A + 2A**:
- **`base/`** chỉ chứa 6 Deployment stateless của `payment-core` (mặc định `ENVIRONMENT: "production"`).
- **PostgreSQL 16 & RabbitMQ 3.13** chạy ngoài cụm (tái sử dụng `infra/local/docker-compose.yml`).
- **`payment-core-secret`** không được commit vào Git để bảo mật và giữ job `gitleaks` luôn xanh.

## Render kiểm tra YAML (không cần cụm K8s)

```bash
kubectl kustomize deploy/k8s/overlays/local
# hoặc nếu đã cài kustomize:
kustomize build deploy/k8s/overlays/local
```

## Chạy thử trên cụm local (ví dụ `kind`)

1. Bật PostgreSQL và RabbitMQ bằng Docker Compose:
   ```bash
   docker compose -f infra/local/docker-compose.yml up -d postgres rabbitmq
   ```

2. Build và nạp image `payment-core:local` vào cụm `kind`:
   ```bash
   docker build -f services/payment-core/Dockerfile -t payment-core:local .
   kind load docker-image payment-core:local
   ```

3. Tạo namespace trước (hoặc apply rồi tạo secret) và tạo `payment-core-secret` trực tiếp trên cụm — thay `<...>` bằng giá trị khớp với `infra/local/docker-compose.yml` (host từ trong Pod trỏ ra máy host, ví dụ `host.docker.internal`):
   ```bash
   kubectl apply -f deploy/k8s/base/namespace.yaml

   kubectl create secret generic payment-core-secret \
     -n payment-platform \
     --from-literal=DATABASE_URL='<DATABASE_URL>' \
     --from-literal=RABBITMQ_URL='<RABBITMQ_URL>'
   ```

4. Áp dụng toàn bộ overlay local:
   ```bash
   kubectl apply -k deploy/k8s/overlays/local
   kubectl get pods -n payment-platform
   ```

5. Kiểm thử gọi API từ máy host:
   ```bash
   kubectl port-forward -n payment-platform svc/payment-core-api 8000:8000
   curl http://localhost:8000/healthz
   ```
