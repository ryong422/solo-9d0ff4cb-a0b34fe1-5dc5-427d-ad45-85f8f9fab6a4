#!/usr/bin/env python3
"""历史商品批量导入的端到端自测。

覆盖需求中的全部保证：

1. 按批导入保留原编号，成功返回导入条数；
2. 导入成功后，普通自动 INSERT 的编号严格大于表内最大编号与此前发出的
   最大编号（含被回滚消耗的编号）；
3. 编号冲突 / 写入失败 -> 整批撤销，行一条不留，序列不改变；
4. 两批导入与自动编号写入交错并发时，上述不变量仍然成立；
5. 写连接池在失败后恢复，连接数不越限。

前置：
- API 已在 BASE_URL（默认 http://127.0.0.1:8000）运行；
- 可选：PSQL_DSN 环境变量给出 psycopg 连接串（默认
  "host=127.0.0.1 port=55432 user=app dbname=demo"），
  提供后做服务端行数 / 序列值核对。

用法：python3 tests/import_selftest.py
"""

from __future__ import annotations

import asyncio
import os
import sys

import httpx
import psycopg

BASE = os.environ.get("BASE_URL", "http://127.0.0.1:8000")
DSN = os.environ.get(
    "PSQL_DSN", "host=127.0.0.1 port=55432 user=app dbname=demo")

failures: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    print(f"[{'PASS' if cond else 'FAIL'}] {name}"
          + (f"  -- {detail}" if detail and not cond else ""))
    if not cond:
        failures.append(f"{name}: {detail}")


def db_state() -> tuple[int, int, int]:
    """返回 (行数, 最大 id, 序列 last_value)。"""
    with psycopg.connect(DSN) as c:
        rows = c.execute("SELECT count(*) FROM items").fetchone()[0]
        max_id = c.execute("SELECT coalesce(max(id), 0) FROM items").fetchone()[0]
        seq = c.execute("SELECT last_value FROM items_id_seq").fetchone()[0]
    return rows, max_id, seq


async def reset_database() -> None:
    """重建与 init.sql 等价的初始状态：20 行、序列停在 20。"""
    with psycopg.connect(DSN) as c:
        c.execute("TRUNCATE items RESTART IDENTITY")
        c.execute(
            "INSERT INTO items (name, price) "
            "SELECT 'item-' || g, round((random()*100)::numeric, 2) "
            "FROM generate_series(1, 20) AS g")
        c.commit()


async def t_basic_import(client: httpx.AsyncClient) -> None:
    await reset_database()
    before = db_state()
    r = await client.post("/items/import", json={"items": [
        {"id": 100, "name": "legacy-100", "price": 12.34},
        {"id": 101, "name": "legacy-101", "price": 56.78},
    ]})
    check("basic import: 200", r.status_code == 200, r.text)
    body = r.json()
    check("basic import: imported=2", body.get("imported") == 2, str(body))
    check("basic import: next_auto_id=102",
          body.get("next_auto_id") == 102, str(body))
    rows, max_id, seq = db_state()
    check("basic import: rows +2", rows == before[0] + 2, f"{before} -> {rows}")
    check("basic import: max id 101", max_id == 101, str(max_id))
    check("basic import: seq pushed to 101", seq == 101, str(seq))

    r = await client.post("/items", json={"name": "new-a", "price": 9.99})
    check("auto insert after import: 200", r.status_code == 200, r.text)
    check("auto insert: id == 102 (> max 101)",
          r.json().get("id") == 102, r.text)
    _, max_id, _ = db_state()
    r = await client.post("/items", json={"name": "new-b", "price": 1.0})
    check("auto insert: id == 103 monotonic",
          r.json().get("id") == 103, r.text)
    check("table max follows", db_state()[1] == max(max_id, 103))


async def t_conflict_rollback(client: httpx.AsyncClient) -> None:
    await reset_database()
    before = db_state()
    # 第一批：3 行里第 2 行与既有 id=5 冲突 -> 整批撤销
    r = await client.post("/items/import", json={"items": [
        {"id": 301, "name": "ok-301", "price": 1.0},
        {"id": 5, "name": "conflict", "price": 2.0},
        {"id": 302, "name": "ok-302", "price": 3.0},
    ]})
    check("conflict: 409", r.status_code == 409, r.text)
    check("conflict: error code id_conflict",
          r.json().get("error") == "id_conflict", r.text)
    after = db_state()
    check("conflict: no rows left", after[0] == before[0], f"{before} -> {after}")
    check("conflict: max id unchanged", after[1] == before[1], str(after))
    check("conflict: sequence unchanged", after[2] == before[2], str(after))

    # 批次内 id 自相矛盾（应用层校验，同样整批拒绝、不动库）
    r = await client.post("/items/import", json={"items": [
        {"id": 401, "name": "a", "price": 1.0},
        {"id": 401, "name": "b", "price": 2.0},
    ]})
    check("duplicate-in-batch: 422", r.status_code == 422, r.text)
    check("duplicate-in-batch: db untouched", db_state() == before,
          str(db_state()))

    # 失败之后，同编号 301 的干净批次应当能正常导入（无残留锁/状态）
    r = await client.post("/items/import", json={"items": [
        {"id": 301, "name": "legacy-301", "price": 1.0},
    ]})
    check("import after failure: 200", r.status_code == 200, r.text)
    check("import after failure: seq now 301", db_state()[2] == 301)


async def t_write_failure_rollback(client: httpx.AsyncClient) -> None:
    """数据库级写入失败（非冲突）同样整批撤销且序列不动。"""
    await reset_database()
    before = db_state()
    # id 超出 bigint 上限（Pydantic 接受任意精度整数，PG 服务端拒绝），
    # 用来制造非冲突类的数据库写入失败，验证同样整批撤销。
    r = await client.post("/items/import", json={"items": [
        {"id": 9223372036854775808, "name": "huge", "price": 1.0},
        {"id": 501, "name": "sibling", "price": 2.0},
    ]})
    check("write failure: rejected", r.status_code in (400, 422), r.text)
    after = db_state()
    check("write failure: no rows left", after[0] == before[0],
          f"{before} -> {after}")
    check("write failure: sequence unchanged", after[2] == before[2],
          str(after))
    # 池恢复后仍可正常写入
    r = await client.post("/items", json={"name": "recover", "price": 1.5})
    check("write failure: pool recovered, auto insert 200",
          r.status_code == 200, r.text)
    check("write failure: auto id still 21", r.json().get("id") == 21, r.text)


async def t_rollback_consumed_id_counts(client: httpx.AsyncClient) -> None:
    """被回滚消耗的序列编号也算“此前发出的最大编号”。"""
    await reset_database()
    # 用一个独立事务取号后回滚：编号被消耗但行不存在
    consumed: int
    with psycopg.connect(DSN) as c:
        c.execute("BEGIN")
        consumed = c.execute("SELECT nextval('items_id_seq')").fetchone()[0]
        c.rollback()
    check("consumed id == 21 then rolled back", consumed == 21, str(consumed))
    # 导入一个比 21 小的历史批次（id 22..23），序列不能倒退到 23 以下
    r = await client.post("/items/import", json={"items": [
        {"id": 22, "name": "h22", "price": 1.0},
        {"id": 23, "name": "h23", "price": 1.0},
    ]})
    check("small import ok", r.status_code == 200, r.text)
    r = await client.post("/items", json={"name": "x", "price": 1.0})
    # 序列此前已发到 21，导入后至少 23；自动编号必须 > 两者
    check("auto id > consumed(21) and max(23)",
          r.status_code == 200 and r.json()["id"] >= 24, r.text)


async def t_interleaved_concurrency(client: httpx.AsyncClient) -> None:
    """两批导入与自动编号写入交错：编号唯一、单调、无丢失回滚残留。"""
    await reset_database()
    start_rows, _, _ = db_state()

    batch_a = {"items": [
        {"id": 500 + i, "name": f"a-{500+i}", "price": 1.0 + i}
        for i in range(50)]}          # 500..549
    batch_b = {"items": [
        {"id": 700 + i, "name": f"b-{700+i}", "price": 2.0 + i}
        for i in range(50)]}          # 700..749
    # 一批注定冲突（含已存在的 id=1），用于验证并发失败回滚
    bad_batch = {"items": [
        {"id": 900, "name": "ok-900", "price": 1.0},
        {"id": 1, "name": "dup", "price": 1.0},
        {"id": 901, "name": "ok-901", "price": 1.0},
    ]}

    async def auto_inserts(n: int) -> list[int]:
        ids = []
        for i in range(n):
            r = await client.post("/items",
                                  json={"name": f"auto-{i}", "price": 0.5})
            if r.status_code == 200:
                ids.append(r.json()["id"])
            await asyncio.sleep(0)
        return ids

    results = await asyncio.gather(
        client.post("/items/import", json=batch_a),
        client.post("/items/import", json=batch_b),
        client.post("/items/import", json=bad_batch),
        auto_inserts(20),
    )
    ra, rb, rbad, auto_ids = results
    check("concurrent batch A committed", ra.status_code == 200, ra.text)
    check("concurrent batch B committed", rb.status_code == 200, rb.text)
    check("concurrent bad batch rejected", rbad.status_code == 409, rbad.text)

    rows, max_id, seq = db_state()
    # 20 初始 + 50 + 50 + 20 自动；坏批次 0 行
    check("concurrent: exact row count",
          rows == start_rows + 50 + 50 + 20, f"rows={rows}")
    with psycopg.connect(DSN) as c:
        hit_900 = c.execute(
            "SELECT count(*) FROM items WHERE id IN (900, 901)").fetchone()[0]
        all_unique = c.execute(
            "SELECT count(*) = count(DISTINCT id) FROM items").fetchone()[0]
        id1_intact = c.execute(
            "SELECT count(*) FROM items WHERE id = 1").fetchone()[0]
    check("concurrent: rolled-back ids absent", hit_900 == 0)
    check("concurrent: all ids unique", all_unique)
    check("concurrent: pre-existing id=1 intact (exactly one row)",
          id1_intact == 1)

    # 自动编号全部唯一且严格大于导入完成后的表内最大/序列水平
    check("concurrent: auto ids unique",
          len(auto_ids) == len(set(auto_ids)), str(auto_ids))
    check("concurrent: 20 auto inserts succeeded",
          len(auto_ids) == 20, str(len(auto_ids)))
    # 自动编号可能在导入前后交错发出；最终序列必须 >= 表内最大编号
    check("concurrent: seq >= table max", seq >= max_id,
          f"seq={seq} max={max_id}")
    # 再发一个自动编号，必须严格大于当前表内最大编号
    r = await client.post("/items", json={"name": "final", "price": 1.0})
    check("concurrent: final auto id > table max",
          r.status_code == 200 and r.json()["id"] > max_id,
          f"{r.text} max={max_id}")
    check("concurrent: final auto id > all earlier auto ids",
          r.json()["id"] > max(auto_ids), r.text)


async def t_pool_health(client: httpx.AsyncClient) -> None:
    s = (await client.get("/pool/stats")).json()
    wp = s["write_pool"]
    check("write pool: slots consistent",
          wp["idle"] + wp["in_use"] + wp["cleaning"] == wp["size"], str(wp))
    check("write pool: connections within limit",
          wp["opened_connections"] <= wp["size"], str(wp))
    check("write pool: no leaked cleaning after tests",
          wp["cleaning"] == 0 and wp["waiting"] == 0, str(wp))


async def main() -> int:
    timeout = httpx.Timeout(60.0)
    async with httpx.AsyncClient(base_url=BASE, timeout=timeout) as client:
        for _ in range(60):
            try:
                if (await client.get("/pool/stats")).status_code == 200:
                    break
            except Exception:
                await asyncio.sleep(1)
        else:
            print(f"API not reachable at {BASE}")
            return 2
        print(f"API up at {BASE}")
        await t_basic_import(client)
        await t_conflict_rollback(client)
        await t_write_failure_rollback(client)
        await t_rollback_consumed_id_counts(client)
        await t_interleaved_concurrency(client)
        await t_pool_health(client)
    print()
    if failures:
        print(f"{len(failures)} FAILURE(S):")
        for f in failures:
            print(" -", f)
        return 1
    print("ALL IMPORT TESTS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
