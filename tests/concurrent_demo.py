#!/usr/bin/env python3
"""本地并发写入演示：两批历史商品导入与自动编号写入交错执行。

前置：服务已启动（docker compose up，或本地 uvicorn）。
用法：python3 tests/concurrent_demo.py
可选环境变量：BASE_URL（默认 http://127.0.0.1:8000）。

演示内容：
1. 重置数据为 20 行初始商品（需要 PSQL_DSN，没有则跳过重置、直接演示）；
2. 并发发起两批保留原编号的导入、一批故意冲突的导入、若干自动编号写入；
3. 打印每个请求的结果与最终编号/序列状态，直观展示：
   - 成功批次保留原编号；
   - 冲突批次整批撤销（409，0 行落库）；
   - 自动编号始终大于表内最大编号且彼此不重复。
"""

from __future__ import annotations

import asyncio
import os

import httpx

BASE = os.environ.get("BASE_URL", "http://127.0.0.1:8000")
DSN = os.environ.get(
    "PSQL_DSN", "host=127.0.0.1 port=55432 user=app dbname=demo")


def try_reset() -> bool:
    try:
        import psycopg
        with psycopg.connect(DSN) as c:
            c.execute("TRUNCATE items RESTART IDENTITY")
            c.execute(
                "INSERT INTO items (name, price) "
                "SELECT 'item-' || g, round((random()*100)::numeric, 2) "
                "FROM generate_series(1, 20) AS g")
            c.commit()
        return True
    except Exception as exc:  # 没有 psycopg / 连不上时跳过
        print(f"(跳过数据重置：{exc})")
        return False


async def main() -> None:
    reset = try_reset()
    timeout = httpx.Timeout(60.0)
    async with httpx.AsyncClient(base_url=BASE, timeout=timeout) as client:
        batch_a = {"items": [
            {"id": 500 + i, "name": f"legacy-a-{500+i}", "price": 10.0 + i}
            for i in range(5)]}
        batch_b = {"items": [
            {"id": 700 + i, "name": f"legacy-b-{700+i}", "price": 20.0 + i}
            for i in range(5)]}
        bad_batch = {"items": [
            {"id": 900, "name": "legacy-900", "price": 1.0},
            {"id": 1, "name": "duplicate-of-existing", "price": 1.0},
        ]}

        async def auto_writes(n: int) -> list[int]:
            ids = []
            for i in range(n):
                r = await client.post(
                    "/items", json={"name": f"auto-{i}", "price": 0.99})
                if r.status_code == 200:
                    ids.append(r.json()["id"])
            return ids

        print("== 并发发起：2 批导入 + 1 批冲突导入 + 8 个自动写入 ==")
        ra, rb, rbad, auto_ids = await asyncio.gather(
            client.post("/items/import", json=batch_a),
            client.post("/items/import", json=batch_b),
            client.post("/items/import", json=bad_batch),
            auto_writes(8),
        )
        print("导入批次 A:", ra.status_code, ra.json())
        print("导入批次 B:", rb.status_code, rb.json())
        print("冲突批次  :", rbad.status_code, rbad.json())
        print("自动写入编号:", auto_ids)
        print("自动编号是否唯一:", len(auto_ids) == len(set(auto_ids)))

        r = await client.post("/items", json={"name": "tail", "price": 1.0})
        print("演示结束前再写一条，编号:", r.json()["id"])
        s = (await client.get("/pool/stats")).json()
        print("写池状态:", s["write_pool"])
        if reset:
            import psycopg
            with psycopg.connect(DSN) as c:
                rows = c.execute("SELECT count(*) FROM items").fetchone()[0]
                mx = c.execute("SELECT max(id) FROM items").fetchone()[0]
                seq = c.execute(
                    "SELECT last_value FROM items_id_seq").fetchone()[0]
                leaked = c.execute(
                    "SELECT count(*) FROM items WHERE id = 900").fetchone()[0]
            print(f"服务端核对：行数={rows} 最大编号={mx} "
                  f"序列值={seq} 冲突批次残留行={leaked}")


if __name__ == "__main__":
    asyncio.run(main())
