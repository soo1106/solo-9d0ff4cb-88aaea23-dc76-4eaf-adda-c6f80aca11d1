"""共享卷“落盘空位”调度器。

多场停机演练共用同一个共享卷。为保护卷，同时真正落盘的日志限定为
``capacity`` 笔（默认 2 笔）。一条日志从**开始模拟原设定的落盘延迟**
起就占住一个空位，直到真实追加 + ``fsync`` 成功或失败才释放；即使
该演练的 UPS 已耗尽、演练已终判，正在写的日志也不会被提前取消或
提前腾位。

排队优先级
----------
1. **仍有供电**（``now < UPS 截止时刻``）的演练优先于已超时演练；
2. 同组内按 **UPS 截止时刻最早者优先**（Earliest Deadline First）；
3. 再按入队时刻（先到先得）与内部序号稳定排序。

若排队的只剩已超时演练，空位仍会分给它们：**同一时刻最多让 1 笔在
获准时就已超时的日志占用空位**，从而始终“至少保持一笔超时日志在
写”，同时另一个空位可立即让给之后到达的有供电演练，不会被超时日志
占满。

排队时间不会暂停或延长 UPS 倒计时：等待期间 ``deadline_mono`` 照常
流逝，所以“排队时间计入 UPS 时限”。是否仍有供电是在准入（拿到空位）
时按当前时刻判断的；已在写的日志不会被抢占，即使写入途中供电耗尽也
会写完才腾位。
"""

from __future__ import annotations

import asyncio
import itertools
import time
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any


def _iso_now() -> str:
    return datetime.now().astimezone().isoformat(timespec="milliseconds")


@dataclass(eq=False)
class SlotRequest:
    """一笔等待/占用共享卷空位的日志写入请求。"""

    drill_id: str
    host_id: str
    host_name: str
    seq: int
    deadline_mono: float | None
    deadline_wall: str | None = None
    payload: Any = None
    enqueued_mono: float = 0.0
    enqueued_wall: str = ""
    granted_mono: float | None = None
    granted_wall: str | None = None
    released_mono: float | None = None
    released_wall: str | None = None
    release_reason: str | None = None
    order: int = 0
    granted_while_expired: bool = False
    _granted: bool = field(default=False, repr=False)
    _registered: bool = field(default=False, repr=False)

    # ------------------------------------------------------------------ 派生量

    def is_alive(self, now: float | None = None) -> bool:
        """是否仍有 UPS 供电；无截止时刻视为仍有供电。"""
        if self.deadline_mono is None:
            return True
        return (now if now is not None else time.monotonic()) < self.deadline_mono

    def wait_seconds(self, now: float | None = None) -> float:
        now = now if now is not None else time.monotonic()
        end = self.granted_mono if self.granted_mono is not None else now
        return max(0.0, end - self.enqueued_mono)

    def held_seconds(self, now: float | None = None) -> float:
        """空位占用时长：自获准（开始模拟落盘延迟）到写入成功/失败。

        返回的是“占位”总时长，不扣除排队等待；排队等待见 ``wait_seconds``。
        """
        if self.granted_mono is None:
            return 0.0
        now = now if now is not None else time.monotonic()
        end = self.released_mono if self.released_mono is not None else now
        return max(0.0, end - self.granted_mono)


class VolumeSlotScheduler:
    """带优先级的共享卷落盘空位信号量（容量默认 2）。"""

    def __init__(self, capacity: int = 2):
        if capacity < 1:
            raise ValueError("capacity 至少为 1")
        self.capacity = capacity
        self._pending: list[SlotRequest] = []
        self._active: list[SlotRequest] = []
        self._conditions: asyncio.Condition = asyncio.Condition()
        self._order = itertools.count()
        self._closed = False
        self.granted_total = 0
        self.released_total = 0
        self.total_wait_seconds = 0.0
        self.max_active_observed = 0

    # -------------------------------------------------------------- 调度核心

    @staticmethod
    def _sort_key(req: SlotRequest, now: float) -> tuple[Any, ...]:
        alive = req.is_alive(now)
        deadline = req.deadline_mono if req.deadline_mono is not None else float("inf")
        return (0 if alive else 1, deadline, req.enqueued_mono, req.order)

    def _register_sync(self, req: SlotRequest, now: float) -> None:
        req.enqueued_mono = now
        req.enqueued_wall = _iso_now()
        req.order = next(self._order)
        req._registered = True
        self._pending.append(req)

    async def register(self, req: SlotRequest) -> None:
        """仅登记入队（不含等待），让调用方能立即向状态 API 展示排队位次。"""
        async with self._conditions:
            if self._closed:
                raise RuntimeError("volume slot scheduler is closed")
            if not req._registered:
                self._register_sync(req, time.monotonic())
                self._conditions.notify_all()

    async def acquire(self, req: SlotRequest) -> None:
        """排队直到拿到空位；返回时 ``req.granted_*`` 已填充。"""
        async with self._conditions:
            if self._closed:
                raise RuntimeError("volume slot scheduler is closed")
            if not req._registered:
                self._register_sync(req, time.monotonic())
            self._conditions.notify_all()
            try:
                while not req._granted:
                    now = time.monotonic()
                    best = min(self._pending, key=lambda item: self._sort_key(item, now))
                    may_grant = len(self._active) < self.capacity
                    if may_grant and not best.is_alive(now):
                        # 只剩超时演练：最多保留 1 笔超时写入，另一个空位留给
                        # 之后到达的有供电演练。
                        may_grant = not any(
                            active.granted_while_expired for active in self._active
                        )
                    if may_grant and best is req:
                        self._pending.remove(req)
                        self._active.append(req)
                        req._granted = True
                        req.granted_mono = now
                        req.granted_wall = _iso_now()
                        req.granted_while_expired = not req.is_alive(now)
                        self.granted_total += 1
                        self.total_wait_seconds += req.wait_seconds(now)
                        self.max_active_observed = max(
                            self.max_active_observed, len(self._active)
                        )
                        self._conditions.notify_all()
                        return
                    await self._conditions.wait()
            except asyncio.CancelledError:
                if not req._granted and req in self._pending:
                    self._pending.remove(req)
                    self._conditions.notify_all()
                raise

    async def release(self, req: SlotRequest, *, reason: str = "persisted") -> float:
        """写入成功/失败后释放空位；返回实际占用秒数。"""
        async with self._conditions:
            held = 0.0
            if req in self._active:
                self._active.remove(req)
                now = time.monotonic()
                req.released_mono = now
                req.released_wall = _iso_now()
                req.release_reason = reason
                held = req.held_seconds(now)
                self.released_total += 1
            self._conditions.notify_all()
            return held

    # -------------------------------------------------------------- 只读视图

    def _request_dict(self, req: SlotRequest, now: float, *, position: int | None = None) -> dict[str, Any]:
        return {
            "drill_id": req.drill_id,
            "host_id": req.host_id,
            "host_name": req.host_name,
            "seq": req.seq,
            "alive": req.is_alive(now),
            "ups_remaining_seconds": (
                None
                if req.deadline_mono is None
                else round(max(0.0, req.deadline_mono - now), 3)
            ),
            "deadline_wall": req.deadline_wall,
            "enqueued_wall": req.enqueued_wall,
            "granted_wall": req.granted_wall,
            "wait_seconds": round(req.wait_seconds(now), 3),
            "held_seconds": round(req.held_seconds(now), 3) if req._granted else None,
            "granted_while_expired": req.granted_while_expired,
            "queue_position": position,
        }

    def snapshot(self) -> dict[str, Any]:
        """给状态 API：空位上限、在写、排队及优先级视图。"""
        now = time.monotonic()
        pending = sorted(self._pending, key=lambda item: self._sort_key(item, now))
        return {
            "capacity": self.capacity,
            "policy": (
                "容量 2；仍有供电的演练优先，按 UPS 截止最早优先（EDF）；"
                "仅剩超时演练排队时，最多保留 1 笔超时日志在写（另一个空位仍留给"
                "之后的有电演练）；空位自模拟落盘延迟开始占用，"
                "直到真实写入成功或失败才释放，UPS 耗尽也不提前腾位；"
                "排队时间照常计入 UPS 时限。"
            ),
            "active_count": len(self._active),
            "pending_count": len(pending),
            "max_active_observed": self.max_active_observed,
            "granted_total": self.granted_total,
            "released_total": self.released_total,
            "total_wait_seconds": round(self.total_wait_seconds, 3),
            "active": [self._request_dict(req, now) for req in self._active],
            "pending": [
                self._request_dict(req, now, position=index + 1)
                for index, req in enumerate(pending)
            ],
        }

    def queue_position(self, req: SlotRequest) -> int | None:
        """该请求当前在排队中的位置（1 起）；已在写/已释放返回 None。"""
        if req._granted:
            return None
        now = time.monotonic()
        pending = sorted(self._pending, key=lambda item: self._sort_key(item, now))
        try:
            return pending.index(req) + 1
        except ValueError:
            return None
