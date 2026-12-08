# PulseBoard —— 实时协作任务台 · 总体规划 v3

> **v3 修订说明**：根据外部评审，修正 6 处技术错误（Kafka 选型理由、ES 重建假设、"不丢不重"承诺、回放游标并发缺陷、多工作区权限路径、Nginx 主动探活假设），并把范围收敛为**模块化单体的核心闭环**。Kafka / Elasticsearch / WebSocket / 物理拆服务降级为后续学习课题，不再压进同一个工期承诺。
> 业务功能见 [BUSINESS_SPEC.md](BUSINESS_SPEC.md)。本文档的原则：**每一条技术断言都要能被验证，不能验证的就标成"待验证"或删掉。**

---

## 目录

0. [先给结论](#0-先给结论)
1. [技术点落点表](#1-技术点落点表)
2. [主题与范围](#2-主题与范围)
3. [参考项目](#3-参考项目)
4. [架构：v1 模块化单体](#4-架构v1-模块化单体)
5. [关键机制](#5-关键机制)
6. [数据模型](#6-数据模型)
7. [API 设计](#7-api-设计)
8. [工程结构与选型](#8-工程结构与选型)
9. [路线：v1 核心闭环 + 后续课题](#9-路线v1-核心闭环--后续课题)
10. [测试策略](#10-测试策略)
11. [CI/CD](#11-cicd)
12. [风险与砍需求预案](#12-风险与砍需求预案)
13. [简历与面试叙事](#13-简历与面试叙事)
14. [我们怎么配合](#14-我们怎么配合)
15. [下一步](#15-下一步)
- [附录](#附录-a参考链接)

---

## 0. 先给结论

1. **选题保留，语言不变**：任务看板作为业务载体、Python 作为主线，评审也认可，不推翻。

2. **v1 只做一件事：把"工作区与权限 → 看板任务 → 评论 → 可靠通知 → SSE 恢复"这条闭环做正确。** 不做 Kafka、不做 ES、不做 WebSocket、不拆服务。单进程模块化单体 + 双副本部署即可。

3. **评审指出的 6 处技术错误全部接受并已在本文修正**（见 0.1）。其中第 4 条（回放游标）是**正确性缺陷**，优先级最高，W2 就要定方案。

4. **工期不再打包承诺**。v1 核心闭环按每周 10–15 小时估 **8–10 周**；后续课题按兴趣逐个追加，不设总工期。把"12 周做完所有"这种承诺删掉，因为它经不起推敲。

5. **产品定位是学习载体，不是商业论证。** "5–50 人小团队需要它""300ms 同步是卖点"都是假设，不作为事实陈述；README 里会明确写"教学项目"。

### 0.1 对评审的回应（勘误与取舍）

| # | 评审意见 | 判断 | 处理 | 补充 |
|---|---------|------|------|------|
| 1 | 引入 Kafka 的理由错误：Redis Streams 已支持多消费组、历史读取、裁剪 | **接受** | 重写 §5.13：明确 Streams 的能力边界；Kafka 的真实增量是分区并行、按时间/大小保留与压缩、生态与团队通用性 | 仍需指出 Streams 的保留是**内存受限**、无分区并行、消费组协调较弱——这些是"弱"，不是"没有" |
| 2 | "保留七天 → 随时从头重建全部索引"不成立 | **接受** | §5.14 改为：**全量重建走 PostgreSQL**，Kafka 只做增量追平与 7 天窗口内的修复；E6 同步改写 | 迁移前的历史从未进入 Kafka，这一点必须写进 ADR |
| 3 | "不丢不重"超出设计 | **接受** | 全文改为"**至少一次投递 + 幂等消费 = 效果上恰好一次**"；新增 §5.3 说明 outbox 重复窗口与 Pub/Sub 缺口补偿 | 通知落库但推送丢失时，靠心跳对账补发，不能只靠 Pub/Sub |
| 4 | bigserial 当回放游标会漏消息 | **接受（最严重）** | 新增 §5.2：给出失败时序，改用**提交序计数器行**；同步改数据模型与 API 语义 | 代价是同看板写入串行化，这个取舍要写进 ADR |
| 5 | 多工作区权限路径不完整 | **接受** | 新增 §5.4：token 不含 workspace/role、`X-Workspace-Id` 上下文、成员缓存、撤销事件、连接拆除 | 非成员一律 404；写路径 fail-closed |
| 6 | readiness ≠ 无损发布；Nginx OSS 无主动探测 | **接受** | §5.10 改为**排水（drain）协议 + 脚本**；明确 Nginx OSS 只有被动检查 | `docker compose up -d` 本身不是滚动更新，这点要在验收里写清 |
| 7 | 范围与工期偏乐观 | **接受** | §9 改为分阶段、不设总工期；v1 砍到核心闭环；前端单独估时（见 9.3） | 8–10 周的估算前提是"每周 10–15h + 前端能写"，仍不是保证 |

**还有一条评审没提、但同样重要**：v1 双副本时，SSE 连接天然落在某一台，通知经 Pub/Sub 广播到另一台——这条链路必须真实跑过，不能只在单进程下测。见 §5.3。

### 0.2 证据清单

| # | 证据 | 证明什么 | 阶段 |
|---|------|---------|------|
| E1 | 压测中 kill 一个副本、重启消费组，通知**不丢、重复无副作用**（随机注入 10% 消费失败） | 至少一次 + 幂等 | v1 |
| E2 | 断网 10 秒，恢复后补齐期间所有事件；并发写入下**无跳号漏发** | 提交序游标 + 回放 | v1 |
| E3 | Argon2 放协程 vs 放限流线程池，loop lag p99 对比 | async 与线程池 | v1 |
| E4 | 连接池预算表 + 打满复盘（503 快速失败而非雪崩） | 池化 | v1 |
| E5 | 双副本：kill 一台后 3 秒切换；排水脚本下发布无 5xx | LB + 优雅停机 | v1（排水脚本可延至 P1） |
| E6 | 搜索索引重建：**PG 全量 + Kafka 增量追平**，文档数一致 | 派生读模型与一致性 | P2 |
| E7 | 停掉 ES，搜索降级 PG，接口不 5xx | 依赖治理 | P2 |

---

## 1. 技术点落点表

| 技术点 | 落点 | 阶段 |
|--------|------|------|
| FastAPI / 异步 | HTTP、SSE 生成器、后台消费者 | v1 |
| 连接池 | async engine（每 worker 一个）+ Redis 池 | v1 |
| 线程池 | Argon2、CSV 导出 | v1 |
| 负载均衡 | Nginx upstream + 被动健康检查 | v1 |
| 高可用 | 双副本 + 无状态 + 优雅停机 + 排水 | v1 |
| SSE | 看板事件流、个人通知流 | v1 |
| Redis | 缓存、Pub/Sub、Streams、presence、限流 | v1 |
| 事务与并发 | outbox、乐观锁、**提交序游标**、幂等键 | v1 |
| 可观测性 | 结构化日志、Prometheus、Grafana、告警 | v1 |
| WebSocket | 在线状态、正在输入、评论即时到达 | P2 |
| 微服务拆分 | 拆 realtime（当连接数成为瓶颈） | P2 |
| Kafka | 事件总线升级（见 §5.13 的真实理由） | P2 |
| Elasticsearch | 全文搜索（全量重建走 PG） | P2 |
| RabbitMQ | 截止提醒 + 邮件（可选） | P2 |

> 三条硬约束：**必须有多人并发写**、**必须有长连接**、**必须有跨进程事件**。三条都落在 v1。

---

## 2. 主题与范围

### 2.1 候选与结论

| 候选 | 覆盖 | 领域 | 演示 | 差异化 | 前端成本 | 结论 |
|------|------|------|------|--------|---------|------|
| A. 实时任务看板 + 通知 | ★★★★★ | ★★★ | ★★★★ | ★★ | 中 | **推荐** |
| B. 工单/审批流 | ★★★★ | ★★★★ | ★★★ | ★★★★ | 中 | 备选，架构复用 |
| C. 在线客服/IM | ★★★★ | ★★★ | ★★★★ | ★★ | 高 | SSE 用不上 |
| D. 实时大屏 | ★★★ | ★★ | ★★★★★ | ★★★ | 低 | 写路径太弱 |
| E. AI 任务编排 | ★★★★ | ★★★★ | ★★★★ | ★★★★ | 中 | 偏离主线 |

A 胜出的唯一理由：读、写、长连接、跨进程事件四者兼备，且业务复杂度低到不会吃掉工程时间。

### 2.2 定位

**PulseBoard**：给 5–50 人小团队的实时任务台——改动秒级可见、断网回来一条不漏、通知可靠且不重复打扰。

> 这是**教学项目**的产品设定，不是市场调研结论。README 的 Non-goals 里会写明。

### 2.3 范围

**v1 核心闭环（8–10 周）**

| 模块 | 内容 |
|------|------|
| 身份 | 注册、登录、刷新、登出、改密码；Argon2 + 限流 |
| 工作区 | 创建、邀请链接、成员列表、角色（owner/admin/member）、移除即时生效 |
| 看板 | 建板、列（todo/active/done + 位置 + WIP 上限） |
| 任务 | CRUD、指派、优先级、截止时间、移动（乐观锁）、软删、详情 |
| 协作 | 评论、@提及、活动时间线 |
| 通知 | 站内通知、未读数、已读；outbox → Streams → 消费 → SSE |
| 实时 | 看板事件流、个人通知流、断线续传 |
| 前端 | 登录页、看板页、任务详情、通知中心、成员管理（共 5 个页面） |
| 运维 | 结构化日志、指标、健康检查、双副本 + Nginx、排水脚本 |

**P2 后续课题（按兴趣，不设工期）**
1. WebSocket：在线状态、正在输入（先问"SSE 真的不够吗"）
2. 拆 realtime 服务（判据：连接数成为 API 实例瓶颈）
3. Kafka（**理由见 §5.13，不是"Streams 做不到"**）
4. Elasticsearch（先做 PG 全量重建，再做增量）
5. RabbitMQ（延迟提醒、死信）
6. 自动滚动发布（Swarm / Traefik / 脚本化蓝绿）

**明确不做**：附件、富文本、拖拽动画、甘特图、工时、CRDT 协同编辑、OAuth、多语言、移动端、Kubernetes、服务网格、多租户计费。

### 2.4 用户故事

**v1**
1. 注册登录，access 15 分钟自动续期。
2. 建工作区、生成邀请链接，同事点开加入。
3. 建板、配列、建任务、指派。
4. 把任务从 doing 移到 done，另一个浏览器 300ms 内看到。
5. 评论并 @同事，对方立刻收到通知，未读数 +1。
6. 关页面 10 分钟再开，通知全在、不重复。
7. 两标签页同改一张卡，后提交者收到 409 与最新版本。
8. 管理员移除成员后，该成员**立刻**失去访问权，已建立的 SSE 连接被关闭。
9. `docker kill` 一个副本，3 秒内切换，无 5xx（排水脚本下发布同样无 5xx）。

**P2**
10. 搜索"登录"，按"指派人=我、状态=进行中"过滤，命中高亮。
11. 停掉 ES，搜索降级 PG，页面提示"结果可能不完整"，接口 200。

---

## 3. 参考项目

| 项目 | 借什么 | 许可 | 时长 |
|------|--------|------|------|
| [Vikunja](https://github.com/go-vikunja/vikunja) | 领域模型、通知、WS hub（只读） | AGPL | 2h |
| [Plane](https://github.com/makeplane/plane) | 产品语义与范围取舍（只读） | AGPL | 1h |
| [full-stack-fastapi-template](https://github.com/fastapi/full-stack-fastapi-template) | 工程骨架、DI、测试、CI | MIT | 2h |
| [encode/broadcaster](https://github.com/encode/broadcaster) | 发布订阅抽象（自己重写 100 行） | BSD-3 | 1h |
| [redis-streams-fastapi-chat](https://github.com/leonh/redis-streams-fastapi-chat) | WS + Streams 最小闭环（P2 再看） | MIT | 0.5h |
| [fastapi-best-practices](https://github.com/zhanymkanov/fastapi-best-practices) | 分层、DI、async 边界 | 文档 | 1h |

**反抄袭自检**：关掉源码能重写吗？知道另一种写法为什么不行吗？许可证允许吗？删掉还能跑吗（只是装饰就删）？

---

## 4. 架构：v1 模块化单体

### 4.1 为什么 v1 是单体

评审的建议是对的：**先把闭环做正确，再拆。** 单体阶段你能用进程内调用调试事件流、用单测覆盖领域逻辑，而不用同时面对网络超时、契约漂移、部署编排三个未知数。

模块化单体的纪律：**四个模块，各自有 `api/`（路由）、`service/`（领域）、`repo/`（数据访问），模块之间只通过 service 函数调用，禁止跨模块直接查表。** 这条纪律就是将来拆分时的切割线。

```
src/pulseboard/
├── identity/    # users, workspaces, memberships, auth
├── task/        # boards, columns, tasks, comments, events, outbox
├── notify/      # notifications, 消费者
├── realtime/    # SSE 连接管理、fanout 订阅
├── events/      # 事件信封、EventBus 端口、MemoryBus / RedisStreamsBus
└── common/      # 配置、日志、DB、Redis、指标、错误
```

### 4.2 v1 拓扑

```
Browser ──HTTPS──> Nginx ──┬─ /api/v1/*  ──> api ×2（单进程，含四模块）
                           ├─ /sse/*     ──> api ×2
                           └─ /          ──> 静态 SPA
api ──> PostgreSQL（3 schema：identity / task / notify）
api ──> Redis（cache / pubsub / streams / presence / 限流）
```

没有 Kafka、没有 ES、没有独立 realtime 进程。**双副本**是为了练 LB 与故障切换，不是为了微服务。

### 4.3 拆分线（留给 P2）

| 未来拆什么 | 触发条件 | 切割线 |
|-----------|---------|--------|
| realtime 独立服务 | 长连接数成为 API 实例内存/文件描述符瓶颈 | `realtime/` + `events/` + SSE/WS 路由 |
| indexer 独立进程 | 索引写入影响 API 延迟 | 新增消费者，不动业务 |
| identity 独立服务 | 认证发布节奏与业务不同 | `identity/` + JWT 密钥 |

拆分前先有：事件契约、e2e 测试、request_id 贯穿。**没有这三样不拆。**

### 4.4 EventBus 端口（v1 就抽）

```python
class EventBus(Protocol):
    async def publish(self, topic: str, key: str, event: Event) -> None: ...
    def subscribe(self, topic: str, group: str) -> AsyncIterator[Event]: ...
```

v1 两个实现：`MemoryBus`（单测）、`RedisStreamsBus`（运行）。P2 加 `KafkaBus` 时，消费者代码不动。

> 注意：抽端口是为了**可测试**和**将来可换**，不是为了证明"我设计得好"。v1 只有一种运行时实现，这是刻意的。

---

## 5. 关键机制

### 5.1 事件流：Outbox → Redis Streams → 消费者（v1）

**要解决的问题**：`UPDATE tasks` 提交后要通知别人。先提交再发消息，进程崩溃 → 事件永久丢失；先发消息再提交，事务回滚 → 幽灵通知。

```sql
BEGIN;
  UPDATE task.tasks SET column_id=$1, position=$2, version=version+1
   WHERE id=$3 AND version=$4 AND deleted_at IS NULL;
  -- 先分配提交序（见 5.2），再写事件与 outbox
  INSERT INTO task.task_events(task_id, board_id, actor_id, type, seq, payload) VALUES (...);
  INSERT INTO task.outbox(event_id, topic, key, payload) VALUES (...);
COMMIT;
```

relay（进程内 asyncio task，多副本安全）：

```sql
SELECT id, event_id, topic, key, payload FROM task.outbox
 WHERE published_at IS NULL ORDER BY id LIMIT 100
   FOR UPDATE SKIP LOCKED;
```

发布到 `XADD pb:events * type=... event_id=... payload=...`，成功后 `UPDATE outbox SET published_at=now()`。

**语义必须说准确（评审第 3 条）**：

| 环节 | 真实保证 | 失败模式 |
|------|---------|---------|
| 业务写入 + outbox | 同一事务，原子 | 无 |
| relay 发布 | 至少一次 | 发布成功后、标记前崩溃 → **重复发布** |
| 消费 | 至少一次 | 处理完未 ACK 崩溃 → 重复消费 |
| 幂等 | 唯一索引 / 版本号 | 保证重复无副作用 |
| **端到端** | **效果上恰好一次** | 不是系统级 exactly-once |

所以对外只写"**至少一次投递 + 幂等消费**"，不写"不丢不重"。重复是设计内允许的，靠 `notifications(user_id, event_id)` 唯一索引和 ES 的 `external version` 吸收。

**为什么不用 DB 轮询当总线**：高频轮询打死数据库，且拿不到消费组、背压、多消费者的练习。

### 5.2 回放游标：必须是提交序，不能是 bigserial（评审第 4 条）

这是全部修正里唯一的**正确性缺陷**，必须先定方案再写代码。

**失败时序**（`bigserial` 在 INSERT 时分配，在 COMMIT 时可见）：

```
T1: BEGIN; INSERT task_event → seq=100;            ← 未提交
T2: BEGIN; INSERT task_event → seq=101; COMMIT;    ← 先提交
读端: SELECT max(seq) → 101; 客户端游标推进到 101
T1: COMMIT;                                        ← 事件 100 现在可见
客户端: WHERE seq > 101                             ← 100 永远读不到
```

序号分配顺序 ≠ 事务提交顺序。只要客户端用 `max(seq)` 推进游标，就会永久跳过晚提交的低序号事件。**断线回放越多，漏得越多。**

**方案 A（v1 采用）：提交序计数器行**

```sql
CREATE TABLE task.board_seq (
    board_id uuid PRIMARY KEY,
    last_seq bigint NOT NULL DEFAULT 0
);

-- 与事件插入在同一个事务里
UPDATE task.board_seq
   SET last_seq = last_seq + 1
 WHERE board_id = $1
RETURNING last_seq;     -- 行锁持有到 COMMIT
```

为什么这就对了：T2 想拿 101，必须先拿到同一行的行锁，而行锁要等 T1 **提交**才释放；所以 101 只能在 100 提交之后才被分配。**分配序 = 提交序（同一看板内）**。T1 回滚会烧掉一个号，产生空洞——游标只要求单调，不要求连续，无害。

代价：**同一看板的写事务串行化**。所以事务里不能有外部 IO（HTTP、S3），必须短。单看板几百 TPS 足够；不同看板之间完全并行。

通知流同理：`notify.user_seq(user_id, last_seq)`，与通知插入同事务。用户级争用远低于看板级。

**方案 B（不推荐，但要知道）**：接受空洞，用"重叠窗口 + 去重 + 定期全量对账"兜底。实现简单，但你不能声称"一条不漏"。

**还有一个容易忽略的点**：relay 按 outbox 自增 id 发布，也可能出现"101 先于 100"（因为 100 提交得晚）。所以 **总线上的顺序也不等于事件顺序**。下游必须幂等，ES 必须用版本号拒绝旧文档覆盖新文档。这一条直接决定 §5.14 的写法。

### 5.3 通知可靠性：至少一次 + 幂等 + 补偿（评审第 3 条）

链路：`task 事件 → notify 消费者 → 落库 → Redis Pub/Sub → SSE 连接`。

**落库是真相，推送只是加速。** 三个补偿点：

1. **消费幂等**：`INSERT ... ON CONFLICT (user_id, event_id) DO NOTHING`；冲突说明已通知过，跳过推送。
2. **Pub/Sub 会丢**：订阅者断连期间的消息不存在，Pub/Sub 没有重放。所以它只能当"低延迟触发器"。
3. **心跳对账**：每条 SSE/WS 连接记录 `last_sent_seq`。每 15 秒心跳时做一次廉价检查：
   - `/sse/me`：`SELECT 1 FROM notifications WHERE user_id=$1 AND user_seq>$2 LIMIT 1`
   - `/sse/boards/{id}`：`SELECT last_seq FROM board_seq WHERE board_id=$1`
   若发现落后，就取最多 200 条补发。Pub/Sub 订阅者重连时，再对**所有本机连接**做一次对账。

这三条合起来，才能说"通知不丢"；只靠 Pub/Sub 说不了。代价是每个连接每 15 秒一次带索引的查询——500 连接约 33 QPS，可接受；后续可按 board 聚合成一次查询。

**验证（E1）**：随机让 10% 的消费在写库后、ACK 前抛异常；再 kill 一个副本；最后比对"事件数 × 收件人数 = 通知行数（去重后）"，并抽查客户端收到的条数。

### 5.4 多工作区与权限上下文（评审第 5 条）

原方案留了三个洞：JWT 里放什么、task/realtime 怎么拿最新成员关系、成员被移除后已建立的连接怎么办。补齐如下。

**Token 只放身份，不放授权**

```json
{"iss":"pulseboard","aud":"pulseboard-api","sub":"<user_id>",
 "sid":"<session_id>","iat":...,"exp":...}
```

不放 `workspace_id`、不放 `role`。理由：15 分钟内权限变更不生效、token 变大、无法撤销。

**工作区上下文走请求头**

- 所有工作区级接口必须带 `X-Workspace-Id`；缺失 → 400，非成员 → **404**（不泄漏存在性）。
- 服务端解析流程：Redis 缓存 `mem:{workspace}:{user}`（值=role，TTL 60s，未命中负缓存 30s）→ 未命中查库/identity 内部接口（150ms 超时）。
- **写路径 fail-closed**：查不到成员关系就 503，不猜。

**撤销要能立刻生效**

```
identity: 同一事务写 memberships 变更 + outbox(membership.revoked)
  → relay → Streams
  → 各副本消费者：DEL mem:{ws}:{user}
  → realtime：关闭该 (user, workspace) 的所有 SSE/WS 连接（close 4003），清 presence
```

`sid` 撤销（登出、改密码）：Redis 里记 `revoked:{sid}`，TTL = token 剩余有效期。校验点：刷新令牌、SSE/WS 建连、敏感写操作。**不做每请求校验**——那是一次多余的 Redis 往返；接受的暴露窗口 ≤ 15 分钟，写进 ADR。

**连接绑定**：SSE/WS 建连时用一次性 ticket 换取 `(user_id, workspace_id, sid)`，三者都绑定到连接；鉴权失败或成员被移除即断开。

**为什么现在就要写清楚**：v1 是单体，可以直接查库，很容易"先跑起来"；但 P2 一拆服务，这三个洞会同时爆。现在定契约，成本最低。

### 5.5 SSE：协议、回放、心跳

**响应头**

```http
Content-Type: text/event-stream; charset=utf-8
Cache-Control: no-cache, no-transform
Connection: keep-alive
X-Accel-Buffering: no
```

**帧**

```
id: 1024
event: task.updated
data: {"task_id":"...","column_id":"...","version":8}

: ping

retry: 3000
```

`id` 用 §5.2 的**提交序**（看板流用 `board_seq`，个人流用 `user_seq`），绝对不要用 uuid 或裸 bigserial。

**断线续传（E2）**

1. 浏览器自动重连并带 `Last-Event-ID: 1024`。
2. 服务端回放 `WHERE seq > 1024 ORDER BY seq LIMIT 500`，再转入实时流。
3. 超过 500 条 → 发 `event: resync`，前端整页刷新（诚实降级）。
4. 前端按 `id` 去重，防止"回放 + 实时"重叠。

**心跳**：15 秒一次注释帧，同时触发 §5.3 的对账。

**Nginx（少一行就延迟十几秒）**

```nginx
location /sse/ {
    proxy_pass http://api_up;
    proxy_http_version 1.1;
    proxy_set_header Connection "";
    proxy_buffering off;
    proxy_cache off;
    gzip off;
    proxy_read_timeout 3600s;
    proxy_send_timeout 3600s;
    add_header X-Accel-Buffering no always;
}
```

**已知限制**：HTTP/1.1 同域 6 个并发连接，多标签页会互相饿死 → 上 HTTP/2，或 SSE 走独立子域。这个坑要亲手踩一次。

### 5.6 WebSocket（P2，先论证再写）

**先回答"SSE 够不够"**：v1 的实时需求（看板更新、通知）都是单向的，SSE 够。WS 只在需要**双向高频**时才有价值：在线状态、正在输入、光标。

- 鉴权：一次性 ticket（同 §5.4），不放 query 里的 JWT。
- 心跳：20s ping，60s 无 pong 断开；`proxy_read_timeout` 要大于心跳。
- 背压：每连接 `asyncio.Queue(maxsize=256)`，满则 close `1013`，绝不无限缓冲。
- 广播：`gather(..., return_exceptions=True)`，慢客户端不能阻塞其他人。
- 撤销：成员被移除 → close `4003`。

### 5.7 SSE vs WS

| 维度 | SSE | WebSocket |
|------|-----|-----------|
| 方向 | 服务端 → 客户端 | 双向 |
| 协议 | 纯 HTTP | Upgrade |
| 自动重连 | 浏览器内置（带 Last-Event-ID） | 自己实现 |
| 断点续传 | 原生 | 自己做 seq/ack |
| 代理友好 | 高 | 中 |
| 适用 | 通知、进度、看板 | 聊天、光标、双向控制 |

**纪律：命令走 HTTP，事实走事件，瞬时状态走 WS。**

### 5.8 连接池（E4）

```
PG 所需连接 ≈ Σ(副本数 × 每副本 worker 数 × (pool_size + max_overflow)) + 运维预留
必须 < max_connections - superuser_reserved_connections
```

v1（单体 ×2 副本，消费者同进程）：

| 进程 | 副本 | worker | pool | overflow | 小计 |
|------|------|--------|------|----------|------|
| api（含 SSE、消费者） | 2 | 2 | 3 | 2 | 20 |
| 迁移 + 运维 | — | — | — | — | 6 |
| **合计** | | | | | **26 / 100** |

v1 的连接池压力很小，这本身是好事：**E4 的实验靠"人为把 pool 调到 1 + 200 并发"制造排队**，而不是靠假装高负载。P2 拆服务后再按真实拓扑重算。

```python
create_async_engine(
    dsn, pool_size=3, max_overflow=2,
    pool_timeout=5,        # 排队 >5s 快速失败，不雪崩
    pool_recycle=1800,
    pool_pre_ping=True,
)
```

**三个坑**：模块导入时建 engine（fork 共享 socket）；`asyncpg + PgBouncer(transaction)` 要 `statement_cache_size=0`；池满时应返回 503 + `Retry-After` 并让 `/readyz` 变 503，而不是全部超时。

### 5.9 线程池与事件循环（E3）

事件循环上只允许"发起 IO 并 await"，不允许超过 1ms 的同步计算。

| 操作 | 性质 | 处理 |
|------|------|------|
| Argon2 哈希（50–100ms） | CPU 密集 | `to_thread.run_sync(..., limiter=CapacityLimiter(2*cpu))` |
| CSV 导出 | CPU + 内存 | 专用 executor + SSE 进度 |
| 同步 SDK | 阻塞 IO | 换 `httpx.AsyncClient`，换不了丢线程池 |

**实验**：`/debug/hash?mode=loop` vs `mode=thread`，后台 100ms 采样的 `loop_lag`，k6 各 50 并发，导出 lag p99 与 `/healthz` p99。预期 800ms vs <25ms。

**为什么线程池不能开大**：GIL 下 CPU 密集多线程只是抢锁更凶。CPU 密集用限流线程池或多进程，IO 密集才谈多线程。

### 5.10 负载均衡与"无损发布"的真实做法（评审第 6 条）

**先把事实摆清**：

- Nginx OSS **只有被动健康检查**（`max_fails`/`fail_timeout`），主动探测是商业版功能。写出 `/readyz` 不会让 Nginx 自动来探。
- `docker compose up -d` 是"停旧起新"，**不是滚动更新**；`--wait` 只保证启动完成，不保证零丢包。
- 硬 kill 一个副本时，**在途请求仍会失败**，只有新请求会被切走。这不是"3 秒无感"，是"新流量无感，旧连接断"。

**目标拆成两个，别混为一谈**：

| 目标 | 做法 | 可达成的指标 |
|------|------|-------------|
| 故障切换 | 双副本 + `max_fails=3 fail_timeout=5s` + 幂等 GET 重试 | 新请求 5 秒内切走；硬 kill 仍有少量 5xx |
| 无损发布 | **排水协议**（下面）+ 交替替换脚本 | 0 个 5xx（可验证） |

**排水协议**（这是"零 5xx"的真正机制）：

```
1. POST /admin/drain（仅回环地址）→ readiness 立刻返回 503，停止接新请求
2. 等 fail_timeout（5s），让 Nginx 的被动检查把该实例标记为不可用
3. 等 in-flight 请求归零（上限 20s）
4. SSE：发 event: server_shutdown + retry: 1000；WS：close 1001
5. 停容器；启动新实例，/readyz 200 后再处理下一台
```

`deploy/rollout.sh` 交替处理两台，k6 恒定速率压测，统计 5xx。**验收看的是这个脚本的输出，不是"我配了 readiness"。**

**P2 可选升级**：Docker Swarm（`order: start-first` + `update_config`）、Traefik（OSS 有主动健康检查）、或蓝绿 + `nginx -s reload` 换 upstream。三者都比脚本重，v1 不值得。

**`/healthz` vs `/readyz`**：liveness 只证明进程活着（不查依赖，否则 DB 抖动会集体重启）；readiness 查 DB + Redis（500ms 超时），drain 时强制 503。

### 5.11 可观测性

结构化 JSON 日志，字段固定 `ts/level/service/version/request_id/user_id/route/status/duration_ms/event`；`contextvars` 贯穿，响应头回写 `X-Request-Id`；禁止打印密码、token、完整 payload。

| 指标 | 用途 |
|------|------|
| `http_request_duration_seconds{route,status}` | p95/p99 |
| `db_pool_in_use` / `db_pool_wait_seconds` | 池打满 |
| `event_loop_lag_seconds` | E3 |
| `sse_connections` | 容量 |
| `outbox_unpublished` | relay 卡住 |
| `stream_pending{group}` | 消费积压（`XPENDING`） |
| `notification_reconcile_total` | 心跳补偿了多少条（§5.3） |
| `sse_last_sent_lag_seconds` | 推送落后真相的最大值 |
| `membership_cache_hit` | 权限缓存健康 |
| `drain_total` | 排水次数 |

**多 worker 的坑**：`prometheus_client` 每进程独立计数会互相覆盖，必须 `PROMETHEUS_MULTIPROC_DIR` + `MultiProcessCollector`。

**告警（5 条）**：5xx > 1%（5m）；API p95 > 500ms（5m）；`stream_pending > 1000`；`outbox_unpublished > 100`；SSE 连接数 5 分钟跌 > 50%。

### 5.12 安全

- **JWT**：RS256 + `kid`，`/.well-known/jwks.json`，本地验签缓存 5 分钟；access 15 分钟，refresh 14 天轮换、只存 sha256、复用即吊销 family。
- **密码**：Argon2id（`time_cost=3, memory=64MB, parallelism=2`），线程池 + 限流；新密码不用 bcrypt。
- **限流**：Redis + Lua 滑动窗口；登录 5 次/分钟（IP + 邮箱）、注册 3 次/小时、普通接口 100 次/分钟/用户。
- **工作区隔离**：`X-Workspace-Id` + 成员缓存；非成员 404；写路径 fail-closed（§5.4）。
- **CORS**：精确 origin；带凭据时不能用 `*`。
- **SSE**：HttpOnly Cookie 或一次性 ticket，token 不进 URL。
- **输入**：pydantic v2 `strict=True`；`client_max_body_size 1m`；全部参数绑定。
- **密钥**：`.env` 不进 git；JWT 私钥轮换支持双 `kid`。

### 5.13 Kafka（P2，先把理由说对）

**修正**：评审指出我原来的理由是错的——Redis Streams **确实**支持多个消费组（`XGROUP`）、历史读取（`XRANGE`）和裁剪（`XADD MAXLEN/MINID`、`XTRIM`）。所以"Streams 做不到多消费组/保留/重放"这句话不成立，已从文档删除。

**真实差异**：

| 维度 | Redis Streams | Kafka |
|------|--------------|-------|
| 消费组 | 支持，组状态在 Redis 内存 | 支持，offset 由 broker 协调 |
| 保留 | 按长度/ID 裁剪，**内存受限** | 按时间/大小，磁盘顺序写，可压缩（compaction） |
| 并行度 | 单 key 空间，吞吐受单 Redis 限制 | 分区级并行，可水平扩 |
| 生态 | 简单，缺成熟监控/连接器 | kafka-exporter、Connect、Schema Registry |
| 运维 | 低 | 高（分区、rebalance、offset） |
| 学习/招聘通用性 | 低 | 高 |

**结论**：本项目的数据量，Streams 完全够用。引入 Kafka 的诚实理由是——**分区并行、按时间保留、生态与团队通用性，以及学习目标本身**。不是"Streams 做不到"。

**如果做，怎么做**：

- topic `pb.events.v1`，6 分区，key=`workspace_id`，保留 7 天，单机 KRaft（副本 1，ADR 里写明生产要 3）。
- 生产者 `acks=all` + `enable.idempotence=true`；消费者手动提交、重试 3 次后进 `pb.events.v1.dlq`。
- **保留期 ≠ 全量历史**：7 天前的数据不在 Kafka 里，迁移前的数据更不在。所以它不能替代 §5.14 的 PG 全量重建。
- 迁移成本：`EventBus` 加一个 adapter + 处理 offset 起点；业务代码零改动。

### 5.14 Elasticsearch（P2，重建以 PG 为准）

**定位**：派生读模型。写永远先落 PG，事件异步索引；ES 挂了写路径不受影响。

**重建策略（评审第 2 条，已改）**：

```
主路径：PG 全量 → 新索引 → 校验 → 别名切换
        分页扫描 tasks/comments（按 id 游标），批量 bulk 写入
增量：切换点之后的变更，从 Kafka 消费追平（若 Kafka 可用）
兜底：不一致时以 PG 为准，重新全量
```

- 从 offset 0 重放只适用于"7 天窗口内的索引损坏"和"增量追平"，**不能**当作全量重建手段。
- 别名原子切换：`tasks_v1` → `tasks_v2`，`_aliases` 一次改完，零停机。
- 幂等：`PUT tasks/_doc/{id}?version={version}&version_type=external`，旧版本事件被 ES 拒绝（409）。

**Mapping 要点**：`workspace_id`/`board_id`/`assignee_id` 用 keyword；`title`/`description` 用中文分析器（先内置 `smartcn`，不够再 IK，IK 版本必须严格匹配）；`updated_at` 用 date；不存大字段。

**搜索接口**：`q` + 过滤器（指派人/列/优先级/标签/时间）+ 高亮 + `search_after` 分页；`workspace_id` 由服务端强制注入，不信客户端。

**降级（E7）**：ES 超时 300ms → 熔断 30 秒 → 回退 PG `pg_trgm` → 响应头 `X-Search-Degraded: true`，接口仍 200。

---

## 6. 数据模型

### 6.1 表

**identity schema**
```sql
CREATE EXTENSION IF NOT EXISTS citext;

users(id uuid pk, email citext unique not null, password_hash text, display_name text,
      avatar_url text, is_active bool default true, created_at timestamptz, updated_at timestamptz)
workspaces(id uuid pk, name text, slug text unique, owner_id uuid, created_at timestamptz)
memberships(workspace_id uuid, user_id uuid,
            role text check (role in ('owner','admin','member')),
            created_at timestamptz, primary key (workspace_id, user_id))
invites(id uuid pk, workspace_id uuid, token_hash text unique, role text,
        expires_at timestamptz, created_by uuid, used_at timestamptz)
refresh_tokens(id uuid pk, user_id uuid, token_hash text unique, family_id uuid,
               expires_at timestamptz, revoked_at timestamptz, created_at timestamptz)
```

**task schema**
```sql
boards(id uuid pk, workspace_id uuid, name text, archived_at timestamptz null, created_at timestamptz)
columns(id uuid pk, board_id uuid, title text,
        category text check (category in ('todo','active','done')),
        position int, wip_limit int null, unique (board_id, position))

-- 提交序计数器（§5.2），与事件插入同事务
board_seq(board_id uuid pk, last_seq bigint not null default 0)

tasks(id uuid pk, board_id uuid, column_id uuid, title text, description text,
      assignee_id uuid null, priority smallint default 2, tags text[] default '{}',
      position numeric(20,10), version int default 1,
      due_at timestamptz null, completed_at timestamptz null,
      created_by uuid, created_at timestamptz, updated_at timestamptz, deleted_at timestamptz null)
task_watchers(task_id uuid, user_id uuid, primary key (task_id, user_id))
comments(id uuid pk, task_id uuid, author_id uuid, body text, mentioned_ids uuid[] default '{}',
         edited_at timestamptz null, deleted_at timestamptz null, created_at timestamptz)

-- seq 来自 board_seq，不是 bigserial
task_events(board_id uuid, seq bigint, task_id uuid, workspace_id uuid,
            actor_id uuid, type text, payload jsonb, created_at timestamptz,
            primary key (board_id, seq))

outbox(id bigserial pk, event_id uuid unique, topic text, key text, payload jsonb,
       headers jsonb, created_at timestamptz, published_at timestamptz null, attempts int default 0)
idempotency_keys(user_id uuid, key text, request_hash text, status smallint,
                 response jsonb, created_at timestamptz, primary key (user_id, key))
```

**notify schema**
```sql
user_seq(user_id uuid pk, last_seq bigint not null default 0)   -- 提交序，同 §5.2

notifications(user_id uuid, user_seq bigint, event_id uuid, type text, payload jsonb,
              read_at timestamptz null, created_at timestamptz,
              primary key (user_id, user_seq),
              unique (user_id, event_id))                       -- 消费幂等
notification_prefs(user_id uuid, type text, enabled bool, primary key (user_id, type))
```

### 6.2 索引

```sql
CREATE INDEX ON task.tasks (board_id, column_id, position) WHERE deleted_at IS NULL;
CREATE INDEX ON task.tasks (assignee_id, updated_at DESC) WHERE deleted_at IS NULL;
CREATE INDEX ON task.tasks USING gin (tags);
CREATE INDEX ON task.task_events (board_id, seq);                 -- 回放
CREATE INDEX ON notify.notifications (user_id, user_seq DESC);     -- 回放
CREATE INDEX ON notify.notifications (user_id) WHERE read_at IS NULL;
CREATE INDEX ON task.outbox (id) WHERE published_at IS NULL;
CREATE EXTENSION IF NOT EXISTS pg_trgm;                            -- v1 搜索 / P2 降级
CREATE INDEX ON task.tasks USING gin (title gin_trgm_ops);
```

### 6.3 三个设计决策

**① 排序用 `numeric` 分数索引**：插入两卡之间 `(prev+next)/2`，避免全表重排；相邻差 < 1e-6 时后台重排。备选 LexoRank（更抗耗尽，更复杂）。

**② 并发用乐观锁**：`UPDATE ... WHERE id=? AND version=?`，`rowcount=0` → 409 + 当前版本。低冲突场景无锁等待；只有"抢占任务"这类高冲突操作才考虑 `FOR UPDATE`。

**③ 软删 + 事件**：`deleted_at` 而非物理删除（事件还要引用），同时发 `task.deleted`。

---

## 7. API 设计

- 前缀 `/api/v1`；资源名复数；动词用 HTTP 方法。
- 错误统一 **RFC 9457 Problem Details** + `code`：`{"type":"/errors/conflict","title":"版本冲突","status":409,"code":"TASK_VERSION_CONFLICT",...}`
- 工作区级接口必须带 `X-Workspace-Id`；非成员返回 404。
- 分页用游标：`?limit=50&cursor=<opaque>`，不用 offset。
- 并发控制：请求体带 `version`。
- 幂等：`Idempotency-Key` 头，用于 `POST /tasks` 与 `/tasks/{id}/move`。
- 时间统一 UTC ISO8601。
- OpenAPI 自动生成，前端 `openapi-typescript` 生成类型，不手写。

| 方法 | 路径 | 阶段 | 说明 |
|------|------|:----:|------|
| POST | `/auth/register` `/auth/login` `/auth/refresh` `/auth/logout` | v1 | 认证 |
| GET | `/users/me` | v1 | 当前用户 |
| POST | `/workspaces`；`/workspaces/{id}/invites` | v1 | 工作区、邀请 |
| POST | `/invites/{token}/accept` | v1 | 接受邀请 |
| GET/PATCH/DELETE | `/workspaces/{id}/members/{uid}` | v1 | 成员管理 |
| GET/POST | `/boards`、`/boards/{id}` | v1 | 看板（含列） |
| PATCH | `/boards/{id}/columns/{cid}` | v1 | 列配置 |
| POST/PATCH/DELETE | `/tasks`、`/tasks/{id}` | v1 | 任务 |
| POST | `/tasks/{id}/move` | v1 | 移动（`column_id` + `position` + `version`） |
| GET/POST | `/tasks/{id}/comments` | v1 | 评论 |
| GET | `/boards/{id}/events?after=<commit_seq>` | v1 | 活动流，游标是**提交序** |
| GET | `/notifications?after=<user_seq>`；`POST /notifications/read` | v1 | 通知 |
| POST | `/realtime/ticket` | v1 | SSE 鉴权票据 |
| GET | `/sse/boards/{id}`、`/sse/me` | v1 | 事件流 |
| POST | `/admin/drain` | v1 | 排水（仅回环地址） |
| GET | `/healthz` `/readyz` `/metrics` | v1 | 运维 |
| GET | `/search?q=` | P2 | 全文搜索 |
| WS | `/ws?ticket=` | P2 | 实时协作 |

**回放语义**必须写进 OpenAPI 描述：`after` 是"客户端已收到的最大提交序"，服务端返回 `seq > after`，客户端按 `seq` 去重。

---

## 8. 工程结构与选型

### 8.1 目录（v1）

```
pulseboard/
├── pyproject.toml / uv.lock
├── docker-compose.yml           # v1 只有 core：pg + redis + nginx + api
├── Dockerfile
├── .github/workflows/ci.yml
├── src/pulseboard/
│   ├── main.py                  # FastAPI 入口（lifespan 建池、起 relay/消费者）
│   ├── common/                  # config, logging, db, redis, metrics, errors, security
│   ├── identity/                # api/ service/ repo/
│   ├── task/                    # api/ service/ repo/
│   ├── notify/                  # consumer/ service/ repo/
│   ├── realtime/                # sse/ connection_registry
│   └── events/                  # Event 信封、EventBus、MemoryBus、RedisStreamsBus
├── migrations/{identity,task,notify}/
├── deploy/{nginx,grafana,prometheus}/
├── scripts/{rollout.sh,seed.py}
├── tests/{unit,integration,e2e,load,chaos}/
└── docs/{adr,refs.md,runbook.md,benchmarks.md}
```

### 8.2 依赖（v1 就这些，别加）

`fastapi` `uvicorn[standard]` `pydantic` `pydantic-settings` `sqlalchemy[asyncio]` `asyncpg` `alembic` `redis[hiredis]` `pyjwt[crypto]` `argon2-cffi` `sse-starlette` `httpx` `structlog` `prometheus-client` `orjson`

开发：`pytest` `pytest-asyncio` `pytest-cov` `testcontainers[postgres,redis]` `ruff` `mypy` `pre-commit` `types-redis` `respx`；外部 `k6`。

P2 才加：`aiokafka`、`elasticsearch[async]`、`aio-pika`（若做 RabbitMQ）。

### 8.3 资源

v1：PG 1G + Redis 256M + api×2 600M + Nginx 64M + 监控 500M ≈ **2.5G**，普通开发机无压力。
P2 加 Kafka（1G）和 ES（1.5G）后才需要 8G 以上；到时用 compose `profiles: [p2]` 隔离，不拖慢 v1。

**Windows 注意**：`.gitattributes` 设 `* text=auto eol=lf`；仓库放 WSL 文件系统（`~/code`），避免 `/mnt/d` 热重载卡顿；Python 固定 **3.12**（3.14 的 C 扩展轮子仍可能缺失）。

---

## 9. 路线：v1 核心闭环 + 后续课题

### 9.1 总览

| 阶段 | 内容 | 周期 | 出口标准 |
|------|------|------|---------|
| **v1** | 核心闭环（下表 W0–W9） | 8–10 周（10–15h/周） | 9 条用户故事全过 + E1–E5 |
| **P2-a** | WebSocket / 拆 realtime | 按兴趣 | 先论证 SSE 不够 |
| **P2-b** | Kafka | 1–2 周 | E6 的增量部分能跑 |
| **P2-c** | ES 搜索 | 2–3 周 | 全量重建 + 降级（E6/E7） |
| **P2-d** | RabbitMQ / 自动发布 | 按兴趣 | 有明确使用场景才做 |

**不设总工期。** v1 结束就可以投简历；P2 是加分项，不是交付条件。

### 9.2 v1 逐周

| 周 | 目标 | 硬验收 |
|----|------|--------|
| W0 | 骨架 | `compose up` 后 `/healthz` 200；CI 绿；1 个 pytest 通过 |
| W1 | 认证 + 工作区 | 注册→登录→刷新→登出 e2e；邀请/加入/移除；成员缓存生效；登录 p95 < 250ms |
| W2 | 看板 + 任务 + **提交序** | CRUD + 移动 + 409；`board_seq` 并发测试通过（下面有专项） |
| W3 | 通知闭环 | outbox → Streams → 消费 → 落库；随机 10% 失败后通知数正确 |
| W4 | SSE + 前端两页 | 两浏览器 300ms 同步；断网 10 秒补齐；登录页 + 看板页可用 |
| W5 | 评论 + 活动流 | @提及触发通知；活动流按提交序回放 |
| W6 | 前端收尾 | 任务详情、通知中心、成员管理、409 交互可用 |
| W7 | 观测 + 双副本 | Grafana 4 面板；`docker kill` 切换；排水脚本 |
| W8 | 演练 + 修缺陷 | E1–E5 全过，报告写进 `docs/benchmarks.md` |
| W9 | 打磨交付 | README、3 分钟 demo、tag `v1.0.0` |

**W2 的专项验收（对应评审第 4 条）**：写一个并发测试——两个事务交错提交（T1 先取号后提交，T2 后取号先提交），断言客户端按游标读取时**没有事件被跳过**。这个测试必须能在旧实现（bigserial）上失败、在新实现（board_seq）上通过。**先写失败的测试，再改实现。**

### 9.3 前端估时（评审第 7 条）

| 页面 | 内容 | 估时 |
|------|------|------|
| 登录/注册 | 表单、错误提示、刷新 | 0.5d |
| 看板 | 列、卡片、新建、移动到列、筛选 | 3d |
| 任务详情 | 描述、评论、@、活动流、409 提示 | 2d |
| 通知中心 | 列表、未读、已读、角标 | 1d |
| 成员管理 | 列表、邀请、角色、移除 | 1d |
| **合计** | 不含拖拽 | **≈ 7.5d（熟手）/ 3 周（生手）** |

**拖拽放到最后**：先用"移动到列"按钮，功能等价。dnd-kit 的动画和边界情况能吃掉 3 天。

### 9.4 砍需求顺序

typing/光标（P2）→ 导出 → 活动流筛选 → 列 WIP 上限 → 排水脚本（保留双副本故障切换）→ 通知偏好。

**不能砍**：提交序、幂等、断线回放、权限撤销。这四样是"正确性"，砍了就变成 demo。

### 9.5 DoD

1. 一条命令跑通验收（`just verify-w3`）
2. 至少 1 个自动化测试覆盖核心路径
3. README 有可复制的演示步骤
4. 主路径无 `TODO: 临时`
5. 能不看代码，2 分钟讲清数据流

### 9.6 时间缩放

| 每周投入 | v1 周期 | 调整 |
|---------|--------|------|
| 30–40h | 5–6 周 | W0+W1 合并 |
| 10–15h | 8–10 周 | 默认 |
| 5h | 14–16 周 | 砍 W5 的活动流筛选、W7 的排水脚本 |

---

## 10. 测试策略

| 层 | 范围 | 工具 | 例子 |
|----|------|------|------|
| 单元 | 领域逻辑，无 IO | pytest | 状态流转、position 计算、收件人计算、权限判定 |
| 并发 | 事务交错 | pytest + 两连接 | **提交序游标不跳号**（W2 专项） |
| 集成 | 单服务 + 真 PG/Redis | testcontainers | 登录、409、outbox、通知幂等 |
| 端到端 | 真实 HTTP | compose + httpx | 建任务 → 事件 → 通知 → SSE 收到 |
| 契约 | 事件 schema | pydantic + 快照 | `task.updated.v1` 向后兼容 |
| 故障注入 | 失败路径 | pytest 钩子 | 10% 消费在 ACK 前抛异常，通知数仍正确 |
| 负载 | 性能基线 | k6 | 100 rps API、500 SSE、发布期间 0 5xx |
| 混沌 | 进程级 | 脚本 + k6 | kill 副本、pause redis、打满连接池 |

**纪律**
- 用**真 Postgres**，不 mock ORM；mock 出来的绿是假绿。
- 每个 bug 先写失败测试。**提交序那个测试必须先能在旧实现上失败。**
- 覆盖率不追数字，追核心路径：认证、任务写入、事件投递、回放、权限撤销。
- 失败注入是常规测试，不是"有空再做"。

---

## 11. CI/CD

```yaml
jobs:
  quality:   # PR：ruff + mypy + pytest（services: pg, redis）
  build:     # main：buildx 构建镜像，push ghcr，tag=sha
  migrate:   # 部署前：一次性容器 alembic upgrade head（每 schema）
  deploy:    # ssh：compose pull && up -d --wait，冒烟失败自动回滚
```

**要点**
- 缓存：`astral-sh/setup-uv`；Docker `cache-from/to=type=gha`。
- 迁移 **expand → migrate → contract**；禁止同版本"加列 + 删旧列"。
- 回滚：镜像 tag 用 commit sha；数据库只前滚。
- 冒烟：登录 + 建任务 + 收 SSE + 读通知，失败自动回滚。
- 密钥：GitHub Secrets；服务器 `.env` 600。
- **`up -d --wait` 不是滚动发布**：部署后必须跑 `rollout.sh` 或接受连接中断（见 §5.10）。

---

## 12. 风险与预案

| 风险 | 概率 | 影响 | 对策 |
|------|------|------|------|
| 前端吃掉一半时间 | 高 | 高 | 先按钮后拖拽；按 9.3 估时；UI 只做 5 页 |
| 提交序影响吞吐 | 中 | 中 | 事务保持短、无外部 IO；单看板串行可接受 |
| SSE 在 Nginx 后不工作 | 高 | 中 | W4 就配；先把"复现→修复"写成笔记 |
| 心跳对账查询变成热点 | 中 | 中 | 每 15s、带索引、按 board/user 聚合；压测验证 |
| 双副本下 Pub/Sub 链路没测 | 中 | 高 | W7 必须真跑双副本，不能只在单进程验证 |
| 排水脚本写不出来 | 中 | 中 | 先保"故障切换"，排水可延到 P1；别声称零 5xx |
| 权限缓存导致越权 | 中 | 高 | 写路径 fail-closed；撤销事件立即 DEL；越权测试 |
| 周期估算仍偏乐观 | 高 | — | 按 9.4 顺序砍；v1 已是完整项目 |
| 陷入"再重构一下" | 高 | 高 | 周五必须能演示；重构只在有测试时做 |
| 抄了 AGPL 代码 | 低 | 高 | 只读不抄 |

**P2 才需要担心的**：Kafka/ES 内存、分词版本、索引一致性、双总线并存。到那时再写进对应 ADR。

---

## 13. 简历与面试叙事

### 13.1 八个 STAR 故事

1. **为什么先单体后拆分**：一个人、每周十几小时，同时练异步、长连接、消息、搜索会失焦。v1 用模块化单体把闭环做正确，拆分留到连接数成为瓶颈时——判据和切割线提前写进了 ADR。
2. **通知为什么"不丢"但不宣称"不重"**：outbox 同事务 → relay 至少一次 → 唯一索引幂等 → Pub/Sub 只做加速 → 心跳按提交序对账补发。讲清"端到端效果上恰好一次"与"系统级 exactly-once"的区别。
3. **回放游标的并发缺陷**（最能让面试官抬头的一题）：
   "bigserial 在 INSERT 时分配、COMMIT 时可见。T1 取 100 后晚提交，T2 取 101 先提交，客户端把游标推到 101，100 就永远读不到。我改成同看板的行锁计数器：取号持有行锁到提交，保证分配序等于提交序。代价是同看板写串行化，所以事务里不能有外部 IO。"
4. **SSE 的选型与三个坑**：单向用 SSE；Nginx `proxy_buffering` 导致延迟；HTTP/1.1 同域 6 连接；`proxy_read_timeout` 断长连接。
5. **连接池打满**：算预算 → 发现超限 → 降池 + readiness 联动 + PgBouncer，前后曲线。
6. **事件循环被 Argon2 卡住**：自建 loop lag，p99 800ms → 限流线程池 → 20ms；顺带讲 GIL。
7. **"readiness 不等于无损发布"**：Nginx OSS 只有被动检查，`compose up -d` 不是滚动更新；真正的零 5xx 靠排水协议 + 交替替换脚本，并用 k6 证明。
8. **（P2）为什么加 Kafka**：诚实版——"Streams 已经支持消费组、历史读取和裁剪，我的数据量它够用。加 Kafka 是为了分区并行、按时间保留和生态；迁移只改 EventBus 适配器。"

> 面试里能主动说"我最初的方案有 6 处错误，是评审指出来的，这是修正记录"，比背完美方案更可信。

### 13.2 三分钟 Demo（v1）

1. 两浏览器两账号同看板 → A 移动卡片 → B 300ms 内更新。
2. B 评论 @A → A 收到通知，未读 +1。
3. A 断网 10 秒，期间 B 改 3 张卡 → A 恢复后 3 条补齐、不重复。
4. 管理员移除 B → B 的 SSE 立刻断开，再访问返回 404。
5. `docker kill` 一个副本 → 新请求 3 秒内切走（诚实展示少量失败连接）。
6. `rollout.sh` 发布 → k6 曲线 0 个 5xx；Grafana 看 QPS/p95/连接数/积压。
7. （P2）搜索 + 停 ES 降级 + 重建索引。

### 13.3 简历条目（v1 完成即可用）

> **PulseBoard｜实时协作任务台**（个人项目｜FastAPI / PostgreSQL / Redis / Nginx / Docker / GitHub Actions）
> - 事件驱动：事务性 Outbox + Redis Streams 消费组 + 幂等消费，实现通知**至少一次投递、重复无副作用**；Pub/Sub 仅作低延迟触发器，靠心跳按提交序对账补发。
> - 正确性：定位并修复"自增序列做回放游标会漏消息"的并发缺陷，改用**同看板行锁计数器**保证分配序 = 提交序，并补了可复现的并发测试。
> - 实时：SSE 承载看板与通知流，支持 `Last-Event-ID` 断线回放；Nginx 双副本 + 排水协议 + 交替替换脚本，压测下发布 **0 个 5xx**。
> - 性能：连接池预算模型；自建 event-loop-lag 指标定位密码哈希阻塞，改限流线程池后 p99 800ms → 20ms。
> - 权限：JWT 不含授权信息，`X-Workspace-Id` + 成员缓存 + 撤销事件，成员被移除后连接立即断开。

---

## 14. 我们怎么配合

具体规则见 `COACHING_CONTRACT.md`，这里只列要点：

- **代码由我分段提供**（一个函数/一个路由/一段配置，≤80 行），每段可直接运行、带验证命令；不给整包代码。
- 每段代码前必须讲：要解决什么问题 → 有哪几种做法 → 为什么选这个 → 代价是什么；代码后给：怎么验证、失败先查哪三处、下一段是什么。
- 你负责：运行、理解、提问、集成、跑实验、记录证据。**"我能讲清"是完成标准，不是"能跑"。**
- 每个工作单元结束更新 `LEARNING_LOG.md` 的「当前状态」；每次会话结束追加记录。
- 每周五 30 分钟 review：看 diff，问 5 个问题（为什么这么写／换一种行不行／失败了会怎样）。
- 提问模板：`目标 / 现象（命令+完整报错+20 行日志）/ 期望 / 已排查 / 最小复现`。
- 三条规矩：每段代码能讲清为什么；每个技术点留下证据；先跑通再优化，优化前先有基线。

---

## 15. 下一步

**本周（W0）只做 5 件事：**

1. `uv python install 3.12` + `uv init` + ruff/mypy/pytest/pre-commit + `.gitattributes`（LF）。
2. `docker compose up` 起 pg16 + redis7 + nginx + 一个空 api。
3. `/healthz`（不查依赖）+ `/readyz`（查 pg/redis）+ structlog + request_id + `/metrics`。
4. CI 跑 `ruff + pytest`，让绿勾出现。
5. 读 3 个项目（fastapi 模板、broadcaster、Vikunja 的 models/notifications），写 `docs/refs.md`；把 §5.2 的失败时序抄一遍，确认你真的理解。

完成标志：`curl localhost/healthz` 返 200，CI 绿，tag `v0.0.1`。

---

## 附录 A：参考链接

| 项目 | 链接 | 许可 | 借什么 |
|------|------|------|--------|
| Vikunja | https://github.com/go-vikunja/vikunja | AGPL-3.0 | 领域模型、通知、WS hub（只读） |
| Plane | https://github.com/makeplane/plane | AGPL-3.0 | 产品语义与取舍（只读） |
| full-stack-fastapi-template | https://github.com/fastapi/full-stack-fastapi-template | MIT | 工程骨架、DI、测试、CI |
| encode/broadcaster | https://github.com/encode/broadcaster | BSD-3 | 发布订阅抽象（自己重写） |
| redis-streams-fastapi-chat | https://github.com/leonh/redis-streams-fastapi-chat | MIT | WS + Streams 最小闭环 |
| fastapi-best-practices | https://github.com/zhanymkanov/fastapi-best-practices | 文档 | 分层、DI、async 边界 |

**文档**：PostgreSQL `FOR UPDATE SKIP LOCKED` / 部分索引 / `citext`；Redis Streams `XADD/XREADGROUP/XAUTOCLAIM/XPENDING`；Nginx `proxy_buffering` 与 upstream；RFC 9457；SSE 规范（WHATWG）。
**P2**：Kafka Quickstart / KRaft；ES `analysis-smartcn`、`version_type=external`、`search_after`、别名与 reindex。

## 附录 B：术语表

| 术语 | 一句话 |
|------|--------|
| Outbox | 事件与业务数据同事务落库，后台搬运，保证不丢 |
| 提交序 | 事务提交的先后顺序；回放游标必须按它推进 |
| 至少一次 | 可能重复，消费端必须幂等 |
| 幂等 | 同一请求执行多次，效果与一次相同 |
| 回放 | 按序号把历史事件重新发给客户端 |
| 对账（reconcile） | 定期比对"已推送"与"真相"，补发差额 |
| 排水（drain） | 发布前先摘流量、等在途完成、再停进程 |
| 背压 | 消费不过来时主动限流或断开，而非无限缓冲 |
| 连接池预算 | 副本 × worker × 池大小，确保不超数据库上限 |
| Last-Event-ID | SSE 重连时浏览器自动带上的"我收到这里了" |

---

*v3｜2026-12-07。修订依据：外部评审的 7 条意见（见 0.1）。下一版更新时，先改 5.2 与 5.10 的验证结果，再动路线。*