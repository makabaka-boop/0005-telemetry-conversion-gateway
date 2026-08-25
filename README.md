# 多格式遥测数据接入与格式转换网关

面向设备运维与数据接入工程师的遥测数据转换服务。采集端以 CSV、JSONL、XML 三种格式上传网关或传感器遥测报文，服务采用流式分块读取，按可配置字段映射规则归一为统一 schema，通过四类校验后入 PostgreSQL，坏记录隔离落盘。

## 核心能力

- 三格式接入：CSV / JSONL / XML
- 分块流式读取（跨块行边界安全）
- 映射配置在线管理：CRUD、版本发布与回滚（`mapping_profiles` 表，默认 `v1`）
- 四类校验：必填字段、时间格式、枚举单位、数值范围
- 坏记录隔离文件 + PostgreSQL `bad_records` 表
- 后台 worker 池 + 分块检查点与断点续跑（`job_checkpoints` 表）
- 幂等重跑留痕（`job_runs` 表），重跑不重复计入
- 坏记录下载、修复子集重提交、设备维度聚合统计
- 核心 API：`POST /jobs`、`GET /jobs/{id}`、`GET /jobs/{id}/records`、`GET /jobs/{id}/bad-records`、`POST /jobs/{id}/rerun`、`/mappings` CRUD、`GET /devices/{id}/metrics`、`GET /healthz`

## 目录结构

```
cmd/server          启动入口、依赖装配、优雅退出
internal/config     环境变量加载
internal/domain     实体与枚举
internal/ingest     三种格式分块读取器
internal/mapping    映射规则解析与应用
internal/validate   四类校验器
internal/store      PostgreSQL 仓储
internal/service    作业编排、幂等重跑
internal/worker     后台执行队列
internal/httpapi    路由、handler、DTO、错误映射
internal/errs       统一错误码
scripts/            冒烟测试脚本
```

## 运行

需要本地或容器化 PostgreSQL。

```bash
# 使用 docker compose 启动 PostgreSQL + 服务
docker compose up --build

# 或本地运行
export DATABASE_URL="postgres://postgres:postgres@localhost:5432/telemetry?sslmode=disable"
go run ./cmd/server
```

服务监听 `:8080`（可通过 `ADDR` 环境变量覆盖）。上传文件持久化到 `UPLOADS_DIR`（默认 `/data/uploads`），坏记录隔离文件写入 `BAD_DIR`（默认 `/data/bad`）。

## API

| 方法 | 路径 | 说明 |
|------|------|------|
| GET  | /healthz | 健康检查，返回 `{"status":"ok"}` |
| POST | /jobs | multipart 上传`file` + `mapping_version` + `format`，返回 `{job_id, state}` |
| GET  | /jobs/{id} | 作业进度与坏记录统计 |
| GET  | /jobs/{id}/records?page=&size= | 分页查看结果 |
| GET  | /jobs/{id}/bad-records | 下载坏记录隔离文件（NDJSON） |
| POST | /jobs/{id}/rerun | 修复子集重提交（可选 `file`），启动新一次运行 |
| POST | /mappings | 创建映射草案（自动分配版本号） |
| GET  | /mappings | 列出全部映射版本 |
| GET  | /mappings/{id} | 查看单个映射版本 |
| PUT  | /mappings/{id} | 编辑草案（发布后不可变） |
| POST | /mappings/{id}/publish | 校验并发布一个草案，使其成为唯一 active 版本 |
| POST | /mappings/{id}/rollback | 回滚到某个已发布版本 |
| GET  | /devices/{id}/metrics | 按设备聚合指标（去重幂等重跑） |

统一错误体：`{"error":{"code","message","details"}}`，错误码见 `internal/errs`。

## 测试与冒烟

```bash
go test -count=1 ./...
go vet ./...
go build ./...

# 冒烟测试（需先启动 PostgreSQL，并确保 DATABASE_URL 可达）
bash scripts/smoke_test.sh
```

## 多架构构建

Dockerfile 使用 buildx 多平台构建，兼容 `linux/arm64` 与 `linux/amd64`。

```bash
docker buildx build --platform linux/amd64,linux/arm64 -t telemetry-gateway .
```

本项目保持 API 服务形态，无前端页面。详见 `PROJECT_SPEC.md`。
