# 多格式遥测数据接入与格式转换网关 项目文档

## 一、业务目标与真实使用者
本服务面向设备运维工程师与数据接入工程师，解决多厂商、多协议采集端上报格式不一致的问题。真实使用场景：运维团队需要把 CSV、JSONL、XML 三种遥测报文统一为一张标准宽表，供后续指标看板、阈值告警与报表分析使用；数据接入工程师通过配置映射规则适配新设备型号，无需改动服务代码。服务以 API 形态运行，监听 8080，无前端页面。

## 二、核心业务闭环
1. 提交作业：调用者 POST /jobs 上传文件并指定映射配置版本。
2. 流式读取：按格式选择分块读取器，逐块读入，避免整文件加载。
3. 字段映射：按可配置映射规则把异构字段归一为统一 schema。
4. 校验：必填字段、时间格式、枚举单位、数值范围四类校验。
5. 分流：合法记录进入结果集并写 PostgreSQL；失败记录连同原因写入坏记录隔离文件。
6. 留存：记录输入摘要、映射版本、转换日志，供审计与重跑。
7. 查询：GET /jobs/{id} 查询进度与坏记录统计，GET /jobs/{id}/records 分页查看结果。
8. 幂等重跑：同一作业可按相同映射版本重跑，结果一致、不重复计入。

## 三、实体字段与关系
- Job：id、input_source、format(csv/jsonl/xml)、mapping_version、state、total_records、success_count、bad_count、started_at、finished_at、input_sha256、created_at。
- MappingProfile：id、name、version、schema(JSON)、rules(JSON)、unit_map、created_at。Job.mapping_version 引用 MappingProfile.version。
- Record：id、job_id、device_id、collected_at、metric_name、metric_value、unit、raw_offset、line_no、created_at。Record.job_id 关联 Job.id。
- BadRecord：id、job_id、line_no、raw_payload、reason_code、reason_message、created_at。BadRecord.job_id 关联 Job.id。
- JobRun（重跑留痕）：id、job_id、run_no、state、mapping_version、started_at、finished_at。同 Job 多次重跑各留一行。

## 四、状态流转与约束
Job.state：PENDING → RUNNING → SUCCEEDED / FAILED / PARTIAL。约束：RUNNING 仅能由后台 worker 推进；SUCCEEDED/FAILED 为终态不可再改；PARTIAL 表示存在坏记录但转换完成；重跑要求旧 Job 处于终态并生成新 JobRun，不原地覆盖统计。数值范围、单位枚举、时间格式由 MappingProfile 校验器在写入前强约束。

## 五、API 输入输出与错误语义
- POST /jobs：multipart 上传文件 + mapping_version；201 返回 {job_id, state}。错误：400 参数或文件格式非法、404 映射版本不存在、413 文件超限、422 空文件或编码错误。
- GET /jobs/{id}：200 返回 {id, state, total_records, success_count, bad_count, progress, mapping_version, started_at, finished_at}；404 作业不存在。
- GET /jobs/{id}/records?page=&size=：200 返回 {items, page, size, total}；400 分页参数非法；404 作业不存在；409 作业尚未完成。
- GET /healthz：200 返回 {status: ok}。
统一错误体：{error:{code,message,details}}，错误码区分 VALIDATION_ERROR、NOT_FOUND、CONFLICT、INTERNAL、UNSUPPORTED_FORMAT、LIMIT_EXCEEDED。

## 六、持久化与变更留存
PostgreSQL 持久化 Job、MappingProfile、Record、JobRun；坏记录隔离文件按作业落盘（如 /data/bad/{job_id}_{run_no}.jsonl）。任何作业状态变更、重跑、映射版本变更都追加 JobRun 或 audit_log 留痕，不做原地删除。结果记录不可变，只增不删。

## 七、模块边界
- cmd/server：main 启动、依赖装配、优雅退出。
- internal/config：环境变量与配置文件加载。
- internal/domain：实体与枚举类型。
- internal/ingest：三种格式分块读取器（csv/jsonl/xml 各一文件），产出原始块。
- internal/mapping：映射规则解析与应用，输出归一记录。
- internal/validate：四类校验器，产出校验错误码。
- internal/store：PostgreSQL 仓储接口与实现、事务。
- internal/service：作业编排、幂等重跑、进度统计。
- internal/worker：后台执行队列与状态推进。
- internal/httpapi：路由、handler、DTO 与错误映射。
- internal/errs：统一错误码。

## 八、关键测试
分块读取边界（块切分跨行、最后一块、空行）；字段映射（不同格式异构字段归一、缺失映射回退）；坏记录隔离（单条坏记录不中断、原因准确）；结果校验（时间、单位枚举、数值范围）；幂等重跑一致性（同输入两次结果一致、JobRun 留痕）；HTTP handler 错误语义测试。

## 九、启动冒烟与验收场景
scripts/smoke_test.sh：构建并启动服务，trap 清理进程与临时数据；先请求 /healthz 确认 200，再提交一个含好/坏混合记录的 CSV 作业，轮询 GET /jobs/{id} 到完成，断言 success_count/bad_count 正确，最后清理。验收场景：三格式各上传一份样本、校验坏记录文件内容、分页拉取结果、用同一映射版本重跑并对比结果一致、Docker 双架构构建通过（linux/arm64 与 linux/amd64）。

## 十、两阶段计划
### 初始核心版本（可完整运行）
交付上述完整闭环：三格式接入、分块流式读取、单版本映射配置、四类校验、坏记录隔离、PostgreSQL 持久化、四个核心 API、幂等重跑、Dockerfile 双架构与 smoke_test.sh。目标规模约 1600～2200 行非测试 Go 有效代码、18～24 个生产 .go 文件，完整可运行，不因规模凑行。文件按模块边界自然拆分。

### 第一次业务扩写（新增真实能力）✅ 已完成
在初始版本之上新增三项真实业务能力，而非凑代码：
1. 映射配置在线管理：MappingProfile 的 CRUD API（POST/GET/PUT /mappings、版本发布与回滚），作业提交时校验并锁定版本。
2. 后台 worker 池与断点续跑：作业队列、并发上限、分块检查点留痕，失败后从断点续跑而非从头重来。
3. 坏记录导出与修复重跑：GET /jobs/{id}/bad-records 下载隔离文件，POST /jobs/{id}/rerun 支持修复后子集重提交，并新增按设备聚合统计 GET /devices/{id}/metrics。

扩写后目标约 2600～3800 行非测试 Go 有效代码、28～40 个生产 .go 文件，最终满足验收规模（非测试 Go 源码严格大于 2000 且小于 5000 行、非测试 .go 文件严格大于 20 且小于 50 个）。新增代码全部由 API、业务服务、后台任务或启动路径真实调用，无死代码、无空实现、无复制粘贴。

## 十一、规模与质量红线
仅统计非测试生产 .go 文件的有效代码行；前端 HTML/CSS/JS/TS、测试代码、vendor、空行与纯注释不计入。禁止为达到规模而增加无调用模块、空实现、无意义包装或重复代码。本项目保持 API 服务形态，不引入前端页面。验收产出 1 条 Bug 数据，规模严格落在 >2000 且 <5000 行、>20 且 <50 个非测试 .go 文件。
