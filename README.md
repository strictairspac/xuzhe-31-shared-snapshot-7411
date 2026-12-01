# 岬桁布桥队·负载测点联签

基础设施 / 数据库 · PostgreSQL 导出快照与跨会话一致读取 · 小型纯后端服务

岬桁布桥队的 8 人部署组分开核验便携桥各测点的承载记录。测量员给出原始点位，复核期间现场仍可提交补测；工程师和报告员从不同连接各自拉取数据。混读会将新旧数值写进同一份联签单，按当前时间截取也无法保证两个导出文件看到同一事务边界。下游部署班根据一致快照安排复测。

## 模块

1. 桥档基准测点
2. 补测事务录入
3. 快照发布与两个分册复核
4. 联签复测交接

## 核心机制

PostgreSQL 真事务导出快照，由两个独立连接导入，并与普通会话的现值对照。Python 核对两个分册恰好覆盖初始集合，并计算超限测点。

快照在同一 PostgreSQL 实例内复演，发布者保持事务打开直到两个读者完成。载荷为整数公斤，独立实验表在执行后清理。

## 启动

```bash
cp .env.example .env
docker compose up --build -d --wait
docker compose exec -T backend python -m scripts.seed_demo
```

API 网关 `http://127.0.0.1:18270`。直接后端端口为 `19270`，数据库端口为 `17770`。
查看 `/health`、`/api/profile` 和 `/openapi.json`。各端口默认仅监听本地回环地址。

| 服务 | 职责 |
|---|---|
| gateway | NGINX API 反向代理 |
| backend | Python 3.11、FastAPI、Pydantic、SQLAlchemy |
| worker | SQL 持久队列、业务执行和运行证据 |
| db | PostgreSQL 16 / 输入、任务、证据和审计 |
| redis | Worker 心跳与依赖健康 |

## 演示权限

三个账户共用本地演示密码 `Xuzhe-lab-2026`。关闭 `SEED_DEMO` 后启动时跳过演示种子。
如需接入其他客户端，使用实际配置覆盖示例签名密钥及数据库口令。

| 账户 | 能力 |
|---|---|
| `viewer@demo.local` | 读取输入、任务和下载已完成证据 |
| `operator@demo.local` | 读取并提交输入和执行任务 |
| `admin@demo.local` | 以上权限及读取审计记录 |

## 业务交班剧本

1. 访问 `http://127.0.0.1:18270/health`，确认数据库与 worker 就绪。
2. POST `/api/auth/login` 取得操作员 JWT。随后的鉴权请求使用 `Authorization: Bearer <access_token>`。
3. GET `/api/batches` 获取交班样本 ID，再 GET `/api/batches/{id}` 读取输入和校验和。
4. POST `/api/batches` 保存这次交班快照，请求示例如下。
5. POST `/api/runs` 携带 `{"input_id":"<新批次 ID>"}` 创建后台执行。
6. GET `/api/runs/{id}` 直到状态为 `succeeded`。在补测 S1 和 S3、撤回 S2 后核对两个只读分册仍能合计出初始 S1、S2、G1，并向部署班复查旧版超限点 S2。
7. GET `/api/runs/{id}/export` 下载 JSON。管理员可以从 `/api/audit` 查到创建、排队和完成记录。

```json
{
  "label": "交班验证",
  "data": {
    "baseline": [
      {
        "point": "S1",
        "load_kg": 920,
        "limit_kg": 950
      },
      {
        "point": "S2",
        "load_kg": 1100,
        "limit_kg": 1000
      },
      {
        "point": "G1",
        "load_kg": 780,
        "limit_kg": 800
      }
    ],
    "corrections": [
      {
        "point": "S1",
        "load_kg": 975,
        "limit_kg": 950
      },
      {
        "point": "S3",
        "load_kg": 600,
        "limit_kg": 650
      }
    ],
    "remove": [
      "S2"
    ],
    "first_book": [
      "S1",
      "S2"
    ]
  }
}
```

## 目录与配置

- `backend/src/domain/` 包含业务规格、输入、样本和机制实现。
- `backend/src/routes/`、`services/`、`repositories/` 对应接口、执行和存取。
- `backend/src/models.py` 定义用户、批次、任务、运行证据与审计表。
- `backend/src/constants.py` 和 OpenAPI 定义角色与运行状态。任务状态依次为 queued、running、succeeded 或 failed。
- `.env.example` 包含回环端口、数据库驱动、Redis 地址、JWT 与 seed 配置。
- 开发时可以用 `docker compose up -d --build backend worker` 单独迭代 Python 服务。BI 或其他下游可读取导出的 JSON。
- 停止并清除本次演示数据使用 `docker compose down -v --remove-orphans`。

## 许可证

本批项目使用 MIT License，见 LICENSE。
