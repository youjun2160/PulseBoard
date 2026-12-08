# PulseBoard

实时协作任务台：改动秒级可见、断网回来一条不漏、通知可靠且不重复打扰。

> **这是一个教学项目，不是商业产品。** 产品定位（"5–50 人小团队需要它"、"300ms 同步是卖点"）
> 是设计假设，不是市场调研结论。项目的目标是练工程正确性，不是验证商业需求。

## 现在能做什么

截至 2026-12-08，项目处于 **W0（骨架）阶段**，只有工程骨架与工具链，**还没有业务代码**。

| 能力 | 状态 |
|------|------|
| 依赖与工具链（uv / ruff / mypy / pytest） | ✅ 可用 |
| 第一个测试 | ✅ 可用 |
| HTTP 服务（`/healthz` `/readyz` `/metrics`） | ⬜ W0-段 3 |
| Docker Compose（pg / redis / nginx / api） | ⬜ W0-段 4 |
| 业务功能（认证、看板、任务、通知、SSE） | ⬜ W1–W8 |

## 快速开始

前置：Python 3.12 由 `.python-version` 固定（`uv` 会自动下载，无需手工安装）、
[uv](https://docs.astral.sh/uv/)。

```powershell
uv sync                            # 建 .venv 并安装依赖
.\.venv\Scripts\pytest.exe         # 跑测试
.\.venv\Scripts\ruff.exe check .   # 静态检查
.\.venv\Scripts\mypy.exe src       # 类型检查
```

期望输出：`1 passed`、`All checks passed!`、`Success: no issues found in 1 source file`。

## 技术栈

- **应用**：Python 3.12 / FastAPI / SQLAlchemy 2（async）/ asyncpg / Alembic
- **数据与实时**：PostgreSQL 16 / Redis 7（Streams、Pub/Sub、缓存、限流）/ SSE
- **交付**：Docker Compose / Nginx / GitHub Actions

## 不做什么（Non-goals）

不做附件、富文本、拖拽动画、甘特图、工时、CRDT 协同编辑、OAuth、多语言、移动端、
Kubernetes、服务网格、多租户计费。

## 文档

| 文档 | 内容 |
|------|------|
| [PROJECT_PLAN.md](PROJECT_PLAN.md) | 技术方案、关键机制、逐周路线 |
| [BUSINESS_SPEC.md](BUSINESS_SPEC.md) | 业务规格（权限矩阵、通知矩阵、状态机） |
| [COACHING_CONTRACT.md](COACHING_CONTRACT.md) | 学习协作约定（怎么教、怎么验收） |
| [LEARNING_LOG.md](LEARNING_LOG.md) | 学习记录与当前进度 |

## 目录

```text
src/pulseboard/   应用代码（当前只有 __init__.py）
tests/            pytest 测试
pyproject.toml    依赖与 ruff / mypy / pytest 配置的唯一来源
uv.lock           依赖解析快照
```
