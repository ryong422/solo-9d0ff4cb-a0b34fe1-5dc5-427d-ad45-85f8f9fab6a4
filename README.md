# 商品库 API（守护式 PostgreSQL 连接池 + 历史商品批量导入）

数据库值班场景：多个应用共用有限的 PostgreSQL 连接。客户端等慢 SQL 超时后，
查询可能仍占着会话；未清理的事务也可能影响下一个请求。本服务用
FastAPI + 自研异步连接池解决这些问题：

- 每个请求可**分别设置**“等待连接的超时”（`acquire_timeout`）和
  “执行查询的超时”（`query_timeout`）；
- 排队中的请求被取消后**立即释放队列名额**（排队不占用连接）；
- 查询超时、客户端断开、SQL 报错后，连接标记为“脏”，**在确认会话
  状态已清理之前绝不再借出**：先做服务端取消（`pg_cancel_backend` 等价的
  CancelRequest）、回滚遗留事务、再用 `SELECT 1` 验证；无法确认的一律
  **关闭并更换新连接**；
- 连接数有硬上限：每条连接始终属于一个槽位，更换时先关旧再开新，
  取消与归还交错也不会越限；
- **只读池**的连接带会话级只读（`default_transaction_read_only=on`），
  查询接口只暴露固定 SELECT；所有写操作走独立的**写连接池**，互不污染。

此外，本服务支持把旧单据引用的**历史商品按批补录**回仍在写入的商品表：

- `POST /items/import` 按批提交商品的**原编号、名称、价格**，保留原编号，
  整批成功返回导入条数，整批失败返回失败原因；
- 每次导入成功后，普通 `INSERT`（`POST /items`）自动分配的下一个编号
  严格大于表内最大编号，也大于此前发出过的最大编号
  （**包括事务回滚消耗掉的编号**）；
- 编号冲突或任何写入失败 -> **整批撤销**，且本次导入**不改变序列**。

## 快速开始

```bash
docker compose up --build
```

- API 文档（Swagger UI）：http://localhost:8000/docs
- 连接池指标：http://localhost:8000/pool/stats（含 `read_pool` / `write_pool`）
- PostgreSQL：`localhost:5432`，用户/密码/库均为 `app`/`app`/`demo`

连接池大小用环境变量控制：只读池 `POOL_SIZE`（默认 4），
写池 `WRITE_POOL_SIZE`（默认 2，见 `docker-compose.yml`）。

## 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/query/normal` | 普通查询（`SELECT ... FROM items LIMIT n`） |
| POST | `/query/slow` | 延时查询（`SELECT pg_sleep(n)`），模拟慢 SQL |
| POST | `/query/error` | 报错查询：`autocommit` 单语句报错；`transaction` 在 `BEGIN` 后报错，故意留下失败事务 |
| GET | `/pool/stats` | 两个连接池的指标：`in_use`、`waiting`、`idle`、`cleaning`、`opened_connections` 及各类计数器 |
| POST | `/demo/burst` | 后台并发发起 n 个慢查询，便于在 `/pool/stats` 观察排队 |
| POST | `/items/import` | **按批导入历史商品**（保留原编号，整批提交或整批撤销） |
| POST | `/items` | **普通写入**：不指定编号，由序列 `nextval` 自动分配 |

查询类接口的请求体都支持 `acquire_timeout` / `query_timeout`（秒，`null` 表示不限）。

响应码约定：`200` 成功；`503` 等连接超时；`504` 查询执行超时；
`400` SQL 错误 / 导入写入失败；`409` 导入编号冲突（整批已撤销）；
`422` 请求体校验失败（如批次内编号重复，此时数据库完全不受影响）；
`502` 连接级故障；`499` 客户端中途断开。

### 批量导入请求 / 响应

```jsonc
// POST /items/import
{
  "items": [
    {"id": 500, "name": "legacy-500", "price": 12.34},
    {"id": 501, "name": "legacy-501", "price": 56.78}
  ]
}
// 200
{"imported": 2, "max_id": 501, "next_auto_id": 502, "status": "committed"}
// 409（编号冲突，整批撤销）
{"error": "id_conflict", "detail": "编号冲突，整批已撤销：duplicate key value ..."}
```

## 编号不变量是怎么保证的

PostgreSQL 序列函数（`nextval` / `setval`）**不参与事务 MVCC**：
事务回滚不会撤销已经发生的 `setval`（已在 PG 16 实测确认）。据此：

1. **导入事务内只写行，绝不触碰序列**。批次用单个事务 + `executemany`
   显式插入原编号；任何一行冲突/失败，事务整体回滚，行一条不留，
   序列因为根本没被调用而保持原值。
2. **事务 COMMIT 成功之后才 `setval`**，且用
   `max(序列当前值, 表内最大编号)` 只往前推、绝不倒退。这样下一次
   普通 `INSERT` 的 `nextval` 必然大于表内最大编号，也大于此前序列
   已发出的最大编号。
3. **写路径串行化**：应用层 `asyncio.Lock` + 数据库会话级咨询锁
   `pg_advisory_lock` 双保险。两批导入（即使来自不同进程/连接）也不会在
   “提交后、推进序列前”交错，杜绝小 max 覆盖大 max。普通自动写入也持
   同一把咨询锁，因此看不到“行已提交、序列还没追上”的中间状态。
4. **回滚消耗的编号天然算数**：普通写入只经 `nextval` 取号，哪怕该事务
   随后回滚，被取走的编号也不会复用——序列本身就是“已发出最大编号”的
   权威记录。
5. 若提交后 `setval` 这一步本身失败（极端情况），咨询锁随会话释放，
   下一次导入会重新按 `max(序列值, 表内 max)` 收敛；已提交的行不受影响。

## 本地并发写入演示

```bash
pip install -r tests/requirements.txt
# 默认连 127.0.0.1:5432；本仓库自测用的本地实例在 55432：
export PSQL_DSN="host=127.0.0.1 port=55432 user=app dbname=demo"
python3 tests/concurrent_demo.py
```

脚本会并发发起两批保留原编号的导入、一批故意冲突的导入和 8 个自动写入，
并打印每个请求的结果、自动编号序列以及服务端核对（行数、最大编号、
序列值、冲突批次残留行数）。可以观察到：成功批次保留原编号；冲突批次
返回 409 且 0 行残留；自动编号严格递增且始终大于当时的表内最大编号。

也可以直接在 `/docs` 页面手动操作：

1. 先 `POST /items/import` 导入一批大编号商品（如 `id=500..504`）；
2. 再 `POST /items` 普通写入，返回的 `id` 从 505 开始；
3. 再导入一批含已存在编号的批次，得到 `409 id_conflict`；
4. `GET /pool/stats` 查看 `write_pool` 计数器（失败事务不会留下脏连接）。

## 自测

```bash
pip install -r tests/requirements.txt
# 只读池自测（需要 API 运行，POOL_SIZE=4）
# 可选 PSQL 连接串用于服务端核对
export PSQL="postgresql://app:app@127.0.0.1:5432/demo"
python tests/selftest.py
# 导入 / 自动编号专项自测（需要 API 运行）
export PSQL_DSN="host=127.0.0.1 port=55432 user=app dbname=demo"
python tests/import_selftest.py
```

`import_selftest.py` 覆盖：基础导入保留原编号、导入后自动编号越界检查、
编号冲突整批回滚（行与序列均不变）、非冲突类写入失败回滚、回滚消耗编号
仍被计入、两批导入与自动写入交错并发（编号唯一/单调/无残留）、
写池槽位与连接数不变量。

只读池自测覆盖：普通查询、排队与并发上限、等连接超时、排队取消释放名额、
查询超时后的连接清理/更换、两类 SQL 报错后的复用、客户端断开、
以及取消与归还交错的压力测试（全程校验
`idle + in_use + cleaning == size` 且 `opened_connections <= size`）。

## 关键设计

- **读写连接池隔离**：只读池连接带会话级只读参数，写池连接无此限制、
  独立限额；写事务的失败状态不会污染只读连接。
- **槽位模型**：池大小固定，每条连接处于 `idle / in_use / cleaning`
  三态之一；更换连接时先关闭旧连接再创建新连接，因此打开的连接数
  永远不会超过上限。
- **排队不持名额**：`acquire()` 的等待者只挂在条件变量上，被取消
  （如客户端断开）时从队列移除即可，不会泄漏连接。
- **脏连接不出借**：归还时若连接可能仍在执行查询（超时/断开）或
  刚发生 SQL 错误，则转入后台清理：先发服务端取消并等待查询任务
  收尾，再回滚遗留事务，最后 `SELECT 1` 验证会话空闲；任何一步失败
  即关闭并新建连接顶替。清理期间该槽位不可借出。
- **借出前把关**：借出时先做本地状态检查；空闲超过
  `checkout_verify_after` 秒（默认 10）的连接额外做一次 `SELECT 1`
  活性验证，防止数据库重启后把已死的空闲连接借给请求。

## 已知限制

- 连接关闭失败（如对端无响应且超时）时，客户端按已关闭记账，服务端
  可能短暂残留连接，依赖 PostgreSQL 的 TCP keepalive 最终回收；
  `/pool/stats` 的 `opened_connections` 是客户端视角。
- 排队唤醒不保证严格 FIFO（`asyncio.Condition` 语义），极端情况下
  可能有请求等待偏久，但都会在自己的 `acquire_timeout` 内得到确定结果。
- 单进程单事件循环；多副本部署时每个进程各有自己的连接池，
  总连接数 = 副本数 ×（`POOL_SIZE` + `WRITE_POOL_SIZE`），需要值班员
  按此规划。跨进程的导入串行化由数据库咨询锁保证，应用层 `asyncio.Lock`
  只在单进程内生效。
- 活性验证只在“借出时”进行；验证通过与实际执行之间的极短窗口内
  连接仍可能失效（此时该请求报错、连接被更换，属正常兜底路径）。
- 批量导入单批上限 1000 行；超大历史数据请分批提交（每批仍是独立的
  全成功/全回滚单位）。
