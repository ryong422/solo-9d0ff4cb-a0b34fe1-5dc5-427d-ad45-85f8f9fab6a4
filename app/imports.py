"""历史商品批量导入（保留原编号）与普通自动编号写入。

编号不变量（值班场景的核心要求）：

- 导入按批提交“原编号 / 名称 / 价格”，**保留原编号**（显式给 id）；
- 每次导入成功后，普通 INSERT 自动分配的下一个编号必须严格大于
  表内最大编号，也大于此前发出过的最大编号（包括被回滚消耗的编号）；
- 批次内任何一行编号冲突或写入失败 -> 整批撤销（行一条都不留）；
- 失败的导入**不得改变序列**。

PostgreSQL 的序列函数（nextval/setval）不走事务 MVCC：事务回滚不会
撤销 setval（已在 PG 16 实测确认）。因此本模块严格遵守：

1. 导入事务内**只做行写入，绝不触碰序列**；
2. 事务 COMMIT 成功之后才执行 setval，且用 GREATEST 把序列只往前推；
3. COMMIT 与 setval 之间用会话级咨询锁串行化（配合应用层 asyncio.Lock），
   避免两批导入交错时“小 max 覆盖大 max”。

普通自动编号 INSERT 只调用 nextval，天然满足“回滚消耗的编号也跳过”。
"""

from __future__ import annotations

import asyncio
import logging
from decimal import Decimal, InvalidOperation
from typing import Any

import psycopg
from psycopg import sql
from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, field_validator

from pool import AsyncPool

logger = logging.getLogger("imports")

# 咨询锁 key（单库内固定常量，只用于本服务的写路径串行化）
ADVISORY_LOCK_KEY = 0x4954454D  # 任意固定 64bit 常量

# 单批行数上限，防止一个超大事务长时间占连接
MAX_BATCH = 1000


class ImportItem(BaseModel):
    id: int = Field(..., description="历史单据引用的原商品编号（保留，不重新分配）",
                    ge=1)
    name: str = Field(..., min_length=1, max_length=200, description="商品名称")
    price: float = Field(..., gt=0, description="商品价格（正数，最多两位小数）")

    @field_validator("name")
    @classmethod
    def _name_not_blank(cls, v: str) -> str:
        v = v.strip()
        if not v:
            raise ValueError("name 不能为空串")
        return v

    @field_validator("price")
    @classmethod
    def _price_two_decimals(cls, v: float) -> float:
        try:
            d = Decimal(str(v))
        except (InvalidOperation, ValueError) as exc:
            raise ValueError("price 不是合法数字") from exc
        # 与 numeric(10,2) 对齐：整数部分最多 8 位、小数最多 2 位
        if d.as_tuple().exponent < -2:
            raise ValueError("price 最多两位小数")
        if d >= Decimal("100000000"):
            raise ValueError("price 超出 numeric(10,2) 范围")
        return v


class ImportBatch(BaseModel):
    items: list[ImportItem] = Field(..., min_length=1, max_length=MAX_BATCH,
                                    description="本批商品（按批整体提交或整体撤销）")

    @field_validator("items")
    @classmethod
    def _unique_ids_in_batch(cls, v: list[ImportItem]) -> list[ImportItem]:
        ids = [it.id for it in v]
        if len(set(ids)) != len(ids):
            dupes = sorted({i for i in ids if ids.count(i) > 1})
            raise ValueError(f"批次内编号重复: {dupes}")
        return v


class NewItem(BaseModel):
    name: str = Field(..., min_length=1, max_length=200)
    price: float = Field(..., gt=0)

    @field_validator("name")
    @classmethod
    def _name_not_blank(cls, v: str) -> str:
        v = v.strip()
        if not v:
            raise ValueError("name 不能为空串")
        return v

    @field_validator("price")
    @classmethod
    def _price_two_decimals(cls, v: float) -> float:
        try:
            d = Decimal(str(v))
        except (InvalidOperation, ValueError) as exc:
            raise ValueError("price 不是合法数字") from exc
        if d.as_tuple().exponent < -2:
            raise ValueError("price 最多两位小数")
        if d >= Decimal("100000000"):
            raise ValueError("price 超出 numeric(10,2) 范围")
        return v


class ImportService:
    """写路径服务：应用层串行化 + 数据库咨询锁 + 提交后推进序列。"""

    def __init__(self, pool: AsyncPool):
        self._pool = pool
        # 单进程内先串行，消除两批导入在 COMMIT/setval 窗口交错的可能
        self._lock = asyncio.Lock()

    async def import_batch(self, batch: ImportBatch) -> dict[str, Any]:
        async with self._lock:
            conn = await self._pool.acquire(None)
            try:
                return await self._import_locked(conn, batch)
            finally:
                # 出错路径下连接可能带着失败事务：交给连接池按脏连接清理，
                # 绝不让带状态的连接回到空闲队列。咨询锁随连接清理/关闭释放。
                dirty = conn.info.transaction_status != psycopg.pq.TransactionStatus.IDLE
                await self._pool.release(conn, dirty=dirty)

    async def _import_locked(
        self, conn: psycopg.AsyncConnection, batch: ImportBatch
    ) -> dict[str, Any]:
        seq_name, seq_id = await self._resolve_sequence(conn)
        # ---- 阶段 1：咨询锁 + 整批事务（只写行，不碰序列）----
        locked = False
        await conn.execute("SELECT pg_advisory_lock(%s)", (ADVISORY_LOCK_KEY,))
        locked = True
        try:
            try:
                async with conn.transaction():
                    async with conn.cursor() as cur:
                        await cur.executemany(
                            "INSERT INTO items (id, name, price) "
                            "VALUES (%(id)s, %(name)s, %(price)s)",
                            [it.model_dump() for it in batch.items],
                        )
                        # 顺带在同事务内算出表内最大编号（含本批），
                        # 用于提交后推进序列。
                        await cur.execute("SELECT max(id) FROM items")
                        max_id = (await cur.fetchone())[0]
                # 离开 with 块即 COMMIT；提交抛错则事务整体回滚，
                # 且由于从未调用 setval，序列保持不变。
            except psycopg.Error as exc:
                # 整批撤销：行已随事务回滚，序列本事务没动过。
                logger.info("import batch rolled back: %s", exc)
                raise
            # ---- 阶段 2：提交成功后才推进序列（只增不减）----
            # setval(seq, N, true) 后，下一次 nextval 返回 N+1。
            # GREATEST 保证只往前推：若此前已发出过更大的编号
            # （例如另一路径把序列推得更高），序列不会倒退。
            async with conn.cursor() as cur:
                await cur.execute(
                    sql.SQL("SELECT last_value FROM {}").format(seq_id))
                current = (await cur.fetchone())[0]
                target = max(int(current), int(max_id))
                await cur.execute(
                    sql.SQL("SELECT setval(%s, %s, true)"),
                    (seq_name, target))
                next_id = target + 1
        finally:
            if locked:
                try:
                    await conn.execute(
                        "SELECT pg_advisory_unlock(%s)", (ADVISORY_LOCK_KEY,))
                except psycopg.Error:
                    logger.warning("advisory unlock failed; session end will release it")
        return {
            "imported": len(batch.items),
            "max_id": max_id,
            "next_auto_id": next_id,
        }

    async def _resolve_sequence(
        self, conn: psycopg.AsyncConnection
    ) -> tuple[str, sql.Composed]:
        """返回 (序列的限定文本名, 用于安全拼接的 Identifier)。"""
        async with conn.cursor() as cur:
            await cur.execute("SELECT pg_get_serial_sequence('items', 'id')")
            row = await cur.fetchone()
        if not row or not row[0]:
            raise RuntimeError("items.id 没有绑定序列，无法自动编号")
        qualified = row[0]
        parts = qualified.split(".")
        if len(parts) != 2:
            raise RuntimeError(f"无法解析序列名: {qualified}")
        return qualified, sql.Identifier(parts[0], parts[1])

    async def insert_auto(self, item: NewItem) -> dict[str, Any]:
        """普通写入：不指定 id，由序列 nextval 自动分配。

        只经过 nextval：即使本事务随后回滚，被消耗的编号也不会复用，
        因此“回滚用掉的编号也算”由序列语义天然保证。

        同样持有写路径咨询锁：导入事务提交后、setval 完成前不会释放锁，
        因此自动写入不可能观察到“行已入库、序列还没追上”的中间状态。
        """
        conn = await self._pool.acquire(None)
        try:
            await conn.execute(
                "SELECT pg_advisory_lock(%s)", (ADVISORY_LOCK_KEY,))
            try:
                async with conn.cursor() as cur:
                    await cur.execute(
                        "INSERT INTO items (name, price) VALUES (%s, %s) "
                        "RETURNING id, name, price",
                        (item.name, item.price),
                    )
                    row = await cur.fetchone()
            finally:
                await conn.execute(
                    "SELECT pg_advisory_unlock(%s)", (ADVISORY_LOCK_KEY,))
            result = {"id": row[0], "name": row[1], "price": float(row[2])}
        except Exception:
            await self._pool.release(conn, dirty=True)
            raise
        await self._pool.release(conn, dirty=False)
        return result


router = APIRouter(prefix="/items", tags=["商品写入"])


def _error_response(status: int, code: str, detail: str) -> JSONResponse:
    return JSONResponse(status_code=status,
                        content={"error": code, "detail": detail})


@router.post("/import", summary="按批导入历史商品（保留原编号，整批成功或整批撤销）")
async def import_items(request: Request, batch: ImportBatch):
    svc: ImportService = request.app.state.import_service
    try:
        result = await svc.import_batch(batch)
    except psycopg.errors.UniqueViolation as exc:
        return _error_response(409, "id_conflict",
                               f"编号冲突，整批已撤销：{exc.diag.message_primary}")
    except psycopg.Error as exc:
        return _error_response(400, "import_failed",
                               f"写入失败，整批已撤销：{type(exc).__name__}: {exc}")
    result["status"] = "committed"
    return result


@router.post("", summary="普通写入：自动分配编号（nextval）")
async def create_item(request: Request, item: NewItem):
    svc: ImportService = request.app.state.import_service
    try:
        return await svc.insert_auto(item)
    except psycopg.Error as exc:
        return _error_response(400, "insert_failed",
                               f"{type(exc).__name__}: {exc}")
