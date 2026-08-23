# 多格式遥测数据接入与格式转换网关

本服务面向设备运维工程师与数据接入工程师，解决多厂商、多协议采集端上报格式不一致的问题。采集端以 CSV、JSONL、XML 三种格式上传遥测报文，服务采用流式分块读取，按可配置字段映射规则归一为统一 schema，通过四类校验（必填字段、时间格式、枚举单位、数值范围）后入 PostgreSQL，坏记录隔离落盘，支持映射配置在线管理、后台 worker 池、断点续跑与幂等重跑。

## 运行环境

- 纯 Go 项目，无前端工程。
- 依赖 PostgreSQL（`docker-compose.yml` 已内置 `postgres:16-alpine`）。
- 服务监听 `:8080`（`ADDR` 可覆盖）。

## 标准命令

```bash
go build ./...          # 编译（构建镜像阶段已执行过一次）
go test -count=1 ./...  # 测试
go vet ./...            # 静态检查
```

启动服务（需先有可达的 PostgreSQL）：

```bash
export DATABASE_URL="postgres://postgres:postgres@localhost:5432/telemetry?sslmode=disable"
go run ./cmd/server
```

或直接：

```bash
docker compose up --build
```

## 常用环境变量

| 变量 | 默认值 | 说明 |
|------|--------|------|
| ADDR | `:8080` | HTTP 监听地址 |
| DATABASE_URL | `postgres://postgres:postgres@localhost:5432/telemetry?sslmode=disable` | PostgreSQL 连接串 |
| BAD_DIR | `/data/bad` | 坏记录隔离文件目录 |
| UPLOADS_DIR | `/data/uploads` | 上传文件持久化目录 |
| MAX_FILE_SIZE | `10<<20` (10MB) | 上传文件大小上限 |
| WORKER_COUNT | `2` | 后台 worker 并发数 |

## 关键 API

| 方法 | 路径 | 说明 |
|------|------|------|
| GET  | /healthz | 健康检查 |
| POST | /jobs | multipart 上传 `file` + `mapping_version` + `format` |
| GET  | /jobs/{id} | 作业进度与坏记录统计 |
| GET  | /jobs/{id}/records?page=&size= | 分页查看结果 |
| GET  | /jobs/{id}/bad-records | 下载坏记录隔离文件（NDJSON） |
| POST | /jobs/{id}/rerun | 修复子集重提交 |
| POST | /mappings | 创建映射草案 |
| GET  | /mappings | 列出全部映射版本 |
| PUT  | /mappings/{id} | 编辑草案 |
| POST | /mappings/{id}/publish | 发布草案 |
| POST | /mappings/{id}/rollback | 回滚版本 |
| GET  | /devices/{id}/metrics | 设备维度聚合指标 |

统一错误体：`{"error":{"code","message","details"}}`。详细模块划分与业务闭环见 `PROJECT_SPEC.md`、`README.md`。

## 冒烟测试

```bash
bash scripts/smoke_test.sh
```

## 镜像构建与验证

```bash
chmod +x build_benzhi_docker.sh
./build_benzhi_docker.sh telemetry-gateway linux/amd64
./build_benzhi_docker.sh telemetry-gateway linux/arm64
docker run -it telemetry-gateway:latest
```

进入容器后可执行 `go build ./...` 验证编译、`go test -count=1 ./...` 验证测试。
