"""停机演练引擎。

状态机
------
Drill.phase:

    ready ──power-outage──▶ outage ──全部设备在 UPS 时限内确认──▶ succeeded
                               │
                               └──UPS 供电耗尽（看门狗）──────▶ failed

规则落地
--------
1. 断电瞬间 ``phase=outage``，此后日志提交一律被 API 层拒绝（409）。
2. 每台主机的收尾协程：先按受理顺序、以 ``flush_delay_seconds`` 为每条延迟
   把已受理日志逐条写入共享卷（真实 JSONL + fsync）；全部落盘后才下发
   关机指令；可达主机再等 ``ack_delay_seconds`` 收到回执并置 confirmed。
3. 多场演练共用同一个卷，落盘空位由 ``VolumeSlotScheduler`` 统一分配：
   同时真正落盘的日志最多 ``slot_capacity`` 笔（默认 2）。每笔日志从开始
   模拟落盘延迟起就占位，真实写入成功或失败才释放；演练终判或 UPS 耗尽
   都不会提前腾位。排队严格按“仍有供电优先 + UPS 截止最早优先（EDF）”，
   只有超时演练在排队时仍会分配空位；排队时间照常消耗 UPS 时限。
4. 两台主机都 confirmed 后，编排器才下发共享存储停机指令；存储经
   ``storage_ack_delay_seconds`` 后确认；全部确认则 succeeded。
5. UPS 看门狗在 ``ups_remaining_seconds`` 后无条件终判 failed，
   ``unconfirmed_devices`` 列出所有未确认关机的设备
   （失联主机 + 尚未收到指令/回执的存储）。
6. 终判后到达的任何回执只记入 ``late_receipts`` 与事件流，绝不回改状态
   或结论；编排器也不会再下发任何停机指令。
"""

from __future__ import annotations

import asyncio
import itertools
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

from .scheduler import SlotRequest, VolumeSlotScheduler
from .schemas import DrillConfigIn, HostConfigIn, LogIn
from .volume import VolumeStore

HOST_IDS = ("h1", "h2")
HOST_NAMES: dict[str, str] = {"h1": "日志主机 h1", "h2": "日志主机 h2"}
STORAGE_ID = "storage"
STORAGE_NAME = "共享存储"

PHASE_READY = "ready"
PHASE_OUTAGE = "outage"
PHASE_SUCCEEDED = "succeeded"
PHASE_FAILED = "failed"

# 设备/主机阶段
HOST_ACCEPTING = "accepting"
HOST_DRAINING = "draining"
HOST_WAITING_SLOT = "waiting_slot"   # 已受理日志在等共享卷落盘空位
HOST_WRITING_LOG = "writing_log"     # 已拿到空位，正在模拟落盘延迟/真实写入
HOST_SHUTTING_DOWN = "shutting_down"
HOST_CONFIRMED = "confirmed"

# 单条日志的落盘空位状态
SLOT_QUEUED = "queued"
SLOT_WRITING = "writing"
SLOT_PERSISTED = "persisted"
SLOT_FAILED = "failed"

STORAGE_IDLE = "idle"          # 尚未收到停机指令（主机未全部确认）
STORAGE_COMMANDED = "commanded"  # 已下发指令，等待回执
STORAGE_CONFIRMED = "confirmed"


class ApiError(Exception):
    """带 HTTP 状态码与机器可读 code 的业务错误。"""

    def __init__(self, status: int, code: str, message: str):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message


def now_iso() -> str:
    return datetime.now().astimezone().isoformat(timespec="milliseconds")


def _deadline_wall(seconds: float) -> str:
    return (datetime.now().astimezone() + timedelta(seconds=seconds)).isoformat(
        timespec="milliseconds"
    )


@dataclass
class Event:
    seq: int
    wall: str
    type: str
    message: str
    elapsed: float | None = None
    data: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "wall": self.wall,
            "elapsed_seconds_since_outage": self.elapsed,
            "type": self.type,
            "message": self.message,
            "data": self.data,
        }


@dataclass
class LogRecord:
    seq: int
    host_id: str
    level: str
    message: str
    accepted_wall: str
    flush_delay_seconds: float
    persisted: bool = False
    persisted_wall: str | None = None
    elapsed_persisted: float | None = None
    volume_path: str | None = None
    slot_state: str | None = None
    slot_granted_wall: str | None = None
    slot_waited_seconds: float | None = None
    slot_ups_remaining_at_grant: float | None = None
    slot_held_seconds: float | None = None
    slot_released_wall: str | None = None
    slot_release_reason: str | None = None
    write_error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "host_id": self.host_id,
            "level": self.level,
            "message": self.message,
            "accepted_wall": self.accepted_wall,
            "flush_delay_seconds": self.flush_delay_seconds,
            "persisted": self.persisted,
            "persisted_wall": self.persisted_wall,
            "elapsed_seconds_since_outage": self.elapsed_persisted,
            "volume_path": self.volume_path,
            "slot": {
                "state": self.slot_state,
                "granted_wall": self.slot_granted_wall,
                "waited_seconds": self.slot_waited_seconds,
                "ups_remaining_seconds_at_grant": self.slot_ups_remaining_at_grant,
                "held_seconds": self.slot_held_seconds,
                "released_wall": self.slot_released_wall,
                "release_reason": self.slot_release_reason,
            },
            "write_error": self.write_error,
        }

    def volume_record(self, drill_id: str) -> dict[str, Any]:
        """写入共享卷 JSONL 的记录结构（与 API 回读结构一致）。"""
        return {
            "schema": "shutdown-drill/log-record/v1",
            "drill_id": drill_id,
            "host_id": self.host_id,
            "seq": self.seq,
            "level": self.level,
            "message": self.message,
            "accepted_at": self.accepted_wall,
            "persisted_at": self.persisted_wall,
            "flush_delay_seconds": self.flush_delay_seconds,
        }


@dataclass
class HostState:
    id: str
    name: str
    unreachable: bool
    flush_delay_seconds: float
    ack_delay_seconds: float
    phase: str = HOST_ACCEPTING
    shutdown_command_wall: str | None = None
    shutdown_command_elapsed: float | None = None
    confirmed_wall: str | None = None
    confirmed_elapsed: float | None = None
    logs: list[LogRecord] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "name": self.name,
            "kind": "log_host",
            "unreachable": self.unreachable,
            "phase": self.phase,
            "flush_delay_seconds": self.flush_delay_seconds,
            "ack_delay_seconds": self.ack_delay_seconds,
            "accepted_log_count": len(self.logs),
            "persisted_log_count": sum(1 for r in self.logs if r.persisted),
            "waiting_slot_count": sum(
                1 for r in self.logs if r.slot_state == SLOT_QUEUED
            ),
            "writing_count": sum(1 for r in self.logs if r.slot_state == SLOT_WRITING),
            "slot_wait_seconds_total": round(
                sum(r.slot_waited_seconds or 0.0 for r in self.logs), 3
            ),
            "shutdown_command_wall": self.shutdown_command_wall,
            "shutdown_command_elapsed_seconds": self.shutdown_command_elapsed,
            "confirmed_wall": self.confirmed_wall,
            "confirmed_elapsed_seconds": self.confirmed_elapsed,
            "logs": [r.to_dict() for r in self.logs],
        }


@dataclass
class StorageState:
    id: str = STORAGE_ID
    name: str = STORAGE_NAME
    kind: str = "shared_storage"
    ack_delay_seconds: float = 1.0
    phase: str = STORAGE_IDLE
    command_wall: str | None = None
    command_elapsed: float | None = None
    confirmed_wall: str | None = None
    confirmed_elapsed: float | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "name": self.name,
            "kind": self.kind,
            "phase": self.phase,
            "ack_delay_seconds": self.ack_delay_seconds,
            "command_wall": self.command_wall,
            "command_elapsed_seconds": self.command_elapsed,
            "confirmed_wall": self.confirmed_wall,
            "confirmed_elapsed_seconds": self.confirmed_elapsed,
        }


@dataclass
class Drill:
    id: str
    config: DrillConfigIn
    created_wall: str
    volume: VolumeStore
    phase: str = PHASE_READY
    outage_wall: str | None = None
    outage_mono: float | None = None
    deadline_wall: str | None = None
    deadline_mono: float | None = None
    hosts: dict[str, HostState] = field(default_factory=dict)
    storage: StorageState = field(default_factory=StorageState)
    events: list[Event] = field(default_factory=list)
    late_receipts: list[dict[str, Any]] = field(default_factory=list)
    unconfirmed_devices: list[dict[str, Any]] = field(default_factory=list)
    failure_reason: str | None = None
    terminal: bool = False
    terminal_event: asyncio.Event = field(default_factory=asyncio.Event)
    all_hosts_confirmed_event: asyncio.Event = field(default_factory=asyncio.Event)
    storage_confirmed_event: asyncio.Event = field(default_factory=asyncio.Event)
    orchestrator_task: asyncio.Task[None] | None = None
    watchdog_task: asyncio.Task[None] | None = None
    storage_task: asyncio.Task[None] | None = None
    host_tasks: list[asyncio.Task[None]] = field(default_factory=list)
    late_tasks: list[asyncio.Task[None]] = field(default_factory=list)
    slot_requests: list[SlotRequest] = field(default_factory=list)
    _event_seq: itertools.count = field(default_factory=itertools.count)


class DrillManager:
    """管理全部演练实例及其后台协程（单进程、单事件循环）。

    所有演练共用一个 ``VolumeStore``，落盘空位由同一个
    ``VolumeSlotScheduler`` 跨演练统一分配。
    """

    def __init__(self, volume: VolumeStore, slot_capacity: int = 2):
        self.volume = volume
        self.scheduler = VolumeSlotScheduler(capacity=slot_capacity)
        self.drills: dict[str, Drill] = {}

    # ------------------------------------------------------------------ 基础

    def get(self, drill_id: str) -> Drill:
        drill = self.drills.get(drill_id)
        if drill is None:
            raise ApiError(404, "DRILL_NOT_FOUND", f"演练不存在: {drill_id}")
        return drill

    def list_summaries(self) -> list[dict[str, Any]]:
        return [
            {
                "id": d.id,
                "phase": d.phase,
                "created_wall": d.created_wall,
                "outage_wall": d.outage_wall,
                "accepted_log_count": sum(len(h.logs) for h in d.hosts.values()),
                "persisted_log_count": sum(
                    1 for h in d.hosts.values() for r in h.logs if r.persisted
                ),
                "unconfirmed_count": len(d.unconfirmed_devices),
                "ups_remaining_seconds": round(self.ups_remaining(d), 3),
                "slot_waiting_count": sum(
                    1
                    for h in d.hosts.values()
                    for r in h.logs
                    if r.slot_state == SLOT_QUEUED
                ),
                "slot_writing_count": sum(
                    1
                    for h in d.hosts.values()
                    for r in h.logs
                    if r.slot_state == SLOT_WRITING
                ),
            }
            for d in self.drills.values()
        ]

    def add_event(
        self,
        drill: Drill,
        event_type: str,
        message: str,
        data: dict[str, Any] | None = None,
        *,
        elapsed: float | None = None,
    ) -> Event:
        if elapsed is None and drill.outage_mono is not None:
            elapsed = round(time.monotonic() - drill.outage_mono, 3)
        event = Event(
            seq=next(drill._event_seq),
            wall=now_iso(),
            type=event_type,
            message=message,
            elapsed=elapsed,
            data=data or {},
        )
        drill.events.append(event)
        return event

    def ups_remaining(self, drill: Drill) -> float:
        if drill.deadline_mono is None:
            return float(drill.config.ups_remaining_seconds)
        return max(0.0, drill.deadline_mono - time.monotonic())

    # ------------------------------------------------------------- 生命周期

    def create_drill(self, config: DrillConfigIn | None = None) -> Drill:
        cfg = config or DrillConfigIn()
        drill_id = "drill-" + uuid.uuid4().hex[:12]
        hosts: dict[str, HostState] = {}
        for host_id in HOST_IDS:
            hc: HostConfigIn = cfg.hosts.get(host_id) or HostConfigIn()
            hosts[host_id] = HostState(
                id=host_id,
                name=HOST_NAMES[host_id],
                unreachable=hc.unreachable,
                flush_delay_seconds=(
                    cfg.flush_delay_seconds
                    if hc.flush_delay_seconds is None
                    else hc.flush_delay_seconds
                ),
                ack_delay_seconds=(
                    cfg.shutdown_ack_delay_seconds
                    if hc.ack_delay_seconds is None
                    else hc.ack_delay_seconds
                ),
            )
        drill = Drill(
            id=drill_id,
            config=cfg,
            created_wall=now_iso(),
            volume=self.volume,
            hosts=hosts,
            storage=StorageState(ack_delay_seconds=cfg.storage_ack_delay_seconds),
        )
        self.drills[drill_id] = drill
        self.add_event(
            drill,
            "drill_created",
            f"演练 {drill_id} 已创建：市电正常，可向两台主机提交日志并调整参数。",
            {"config": cfg.model_dump()},
        )
        return drill

    def update_config(self, drill: Drill, config: DrillConfigIn) -> Drill:
        if drill.phase != PHASE_READY:
            raise ApiError(
                409,
                "CONFIG_LOCKED",
                "断电后演练参数已锁定，不能修改；请新建一次演练。",
            )
        drill.config = config
        for host_id, host in drill.hosts.items():
            hc = config.hosts.get(host_id) or HostConfigIn()
            host.unreachable = hc.unreachable
            host.flush_delay_seconds = (
                config.flush_delay_seconds
                if hc.flush_delay_seconds is None
                else hc.flush_delay_seconds
            )
            host.ack_delay_seconds = (
                config.shutdown_ack_delay_seconds
                if hc.ack_delay_seconds is None
                else hc.ack_delay_seconds
            )
        drill.storage.ack_delay_seconds = config.storage_ack_delay_seconds
        self.add_event(
            drill, "config_updated", "演练参数已更新。", {"config": config.model_dump()}
        )
        return drill

    def submit_log(self, drill: Drill, host_id: str, payload: LogIn) -> LogRecord:
        host = drill.hosts.get(host_id)
        if host is None:
            raise ApiError(
                404, "UNKNOWN_HOST", f"未知主机 id: {host_id}，只支持 {HOST_IDS}"
            )
        if drill.phase != PHASE_READY:
            # 核心规则：断电后主机拒收新日志。
            raise ApiError(
                409,
                "LOG_REJECTED_POWER_LOST",
                f"市电已中断（演练阶段 {drill.phase}），{host.name} 拒收新日志。",
            )
        record = LogRecord(
            seq=len(host.logs) + 1,
            host_id=host_id,
            level=payload.level,
            message=payload.message,
            accepted_wall=now_iso(),
            flush_delay_seconds=host.flush_delay_seconds,
        )
        host.logs.append(record)
        self.add_event(
            drill,
            "log_accepted",
            f"{host.name} 受理日志 #{record.seq}（{record.level}）：{record.message}",
            {
                "host_id": host_id,
                "seq": record.seq,
                "level": record.level,
                "message": record.message,
                "flush_delay_seconds": record.flush_delay_seconds,
            },
        )
        return record

    async def trigger_outage(self, drill: Drill) -> Drill:
        if drill.phase != PHASE_READY:
            raise ApiError(
                409,
                "OUTAGE_ALREADY_STARTED",
                f"断电流程已启动（当前阶段 {drill.phase}），不能重复触发。",
            )
        drill.phase = PHASE_OUTAGE
        drill.outage_mono = time.monotonic()
        drill.outage_wall = now_iso()
        drill.deadline_mono = drill.outage_mono + drill.config.ups_remaining_seconds
        drill.deadline_wall = _deadline_wall(drill.config.ups_remaining_seconds)
        self.add_event(
            drill,
            "power_outage",
            f"市电中断！UPS 接管供电，剩余 {drill.config.ups_remaining_seconds:g}s；"
            "两台主机即日起拒收新日志，先收尾已受理日志再关机。",
            {
                "ups_remaining_seconds": drill.config.ups_remaining_seconds,
                "deadline_wall": drill.deadline_wall,
            },
            elapsed=0.0,
        )
        drill.orchestrator_task = asyncio.create_task(self._orchestrate(drill))
        return drill

    # ------------------------------------------------------------- 编排协程

    async def _orchestrate(self, drill: Drill) -> None:
        drill.watchdog_task = asyncio.create_task(self._ups_watchdog(drill))
        try:
            drill.host_tasks = [
                asyncio.create_task(self._host_sequence(drill, host))
                for host in drill.hosts.values()
            ]

            hosts_waiter = asyncio.create_task(drill.all_hosts_confirmed_event.wait())
            terminal_waiter = asyncio.create_task(drill.terminal_event.wait())
            await asyncio.wait(
                {hosts_waiter, terminal_waiter},
                return_when=asyncio.FIRST_COMPLETED,
            )
            for waiter in (hosts_waiter, terminal_waiter):
                if not waiter.done():
                    waiter.cancel()

            if drill.terminal:
                # UPS 看门狗已终判失败；主机协程继续跑完，其回执将走迟到记录。
                return

            # 闸门：两台主机都确认关机后，才下发存储停机指令。
            self._command_storage(drill)
            drill.storage_task = asyncio.create_task(self._storage_sequence(drill))

            storage_waiter = asyncio.create_task(drill.storage_confirmed_event.wait())
            terminal_waiter = asyncio.create_task(drill.terminal_event.wait())
            await asyncio.wait(
                {storage_waiter, terminal_waiter},
                return_when=asyncio.FIRST_COMPLETED,
            )
            for waiter in (storage_waiter, terminal_waiter):
                if not waiter.done():
                    waiter.cancel()
            # 成功终判由 _ingest_storage_ack 完成；失败终判由看门狗完成。
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # 编排异常也要让演练进入终态，避免 API 永久挂起
            self.add_event(
                drill, "orchestrator_error", f"编排器异常: {exc!r}", {"error": repr(exc)}
            )
            if not drill.terminal:
                self._finalize_failure(drill, reason="orchestrator_error")

    async def _ups_watchdog(self, drill: Drill) -> None:
        """UPS 时限到点即判失败；演练提前成功时 terminal_event 置位后正常退出。"""
        try:
            await asyncio.wait_for(
                drill.terminal_event.wait(),
                timeout=drill.config.ups_remaining_seconds,
            )
        except asyncio.TimeoutError:
            self._finalize_failure(drill, reason="ups_exhausted")

    async def _host_sequence(self, drill: Drill, host: HostState) -> None:
        try:
            # 1) 收尾：把已受理日志逐条写入共享卷。
            host.phase = HOST_DRAINING
            self.add_event(
                drill,
                "host_draining",
                f"{host.name} 进入收尾：等待 {len(host.logs)} 条已受理日志写入共享卷。",
                {"host_id": host.id, "pending_logs": len(host.logs)},
            )
            for record in host.logs:
                if record.persisted:
                    continue
                await self._persist_with_slot(drill, host, record)

            # 2) 日志全部落盘后才关机。
            failed_logs = sum(1 for r in host.logs if r.slot_state == SLOT_FAILED)
            host.phase = HOST_SHUTTING_DOWN
            host.shutdown_command_wall = now_iso()
            host.shutdown_command_elapsed = self._elapsed(drill)
            suffix = f"（{failed_logs} 条写入失败，其余已落盘）" if failed_logs else ""
            self.add_event(
                drill,
                "host_shutdown_command",
                f"日志收尾结束{suffix}，向 {host.name} 下发关机指令"
                f"（模拟回执延迟 {host.ack_delay_seconds:g}s，失联={host.unreachable}）。",
                {
                    "host_id": host.id,
                    "ack_delay_seconds": host.ack_delay_seconds,
                    "unreachable": host.unreachable,
                },
                elapsed=host.shutdown_command_elapsed,
            )

            if host.unreachable:
                self.add_event(
                    drill,
                    "host_unreachable",
                    f"{host.name} 失联：供电窗口内无关机回执；另一台主机不受影响，照常收尾。",
                    {"host_id": host.id},
                )
                # 终判后再模拟一条迟到回执，专门验证“不改判”。
                drill.late_tasks.append(
                    asyncio.create_task(self._simulate_late_receipt(drill, host))
                )
                return

            await asyncio.sleep(host.ack_delay_seconds)
            self._ingest_host_ack(drill, host, source="shutdown_ack")
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.add_event(
                drill,
                "host_sequence_error",
                f"{host.name} 收尾协程异常: {exc!r}",
                {"host_id": host.id, "error": repr(exc)},
            )

    async def _persist_with_slot(
        self, drill: Drill, host: HostState, record: LogRecord
    ) -> None:
        """占一个共享卷空位 → 原设定落盘延迟 → 真实追加 → 成功/失败才释放。

        占位从**开始模拟落盘延迟**时算起；排队时间照常消耗 UPS 时限。
        演练终判后日志仍会继续写完，空位只在真实写入结束后释放
        （``held_seconds`` 含排队等待 + 落盘延迟；落盘延迟本身从获准开始计）。
        """
        req = SlotRequest(
            drill_id=drill.id,
            host_id=host.id,
            host_name=host.name,
            seq=record.seq,
            deadline_mono=drill.deadline_mono,
            deadline_wall=drill.deadline_wall,
            payload=record,
        )
        record.slot_state = SLOT_QUEUED
        drill.slot_requests.append(req)

        # 2) 排队阶段：主机处于“等位”，每次排队位次变化记一条事件。
        await self.scheduler.register(req)  # 先登记，状态 API 立即可见排队位次
        announced_position = self.scheduler.queue_position(req)
        self.add_event(
            drill,
            "volume_slot_queued",
            f"{host.name} 日志 #{record.seq} 排队等共享卷落盘空位"
            f"（当前第 {announced_position} 位）。",
            {"host_id": host.id, "seq": record.seq, "queue_position": announced_position},
        )
        if announced_position is not None:
            host.phase = HOST_WAITING_SLOT
        was_waiting = False
        acquire_task = asyncio.create_task(self.scheduler.acquire(req))
        try:
            while True:
                done, _ = await asyncio.wait({acquire_task}, timeout=0.1)
                if done:
                    break
                position = self.scheduler.queue_position(req)
                if position is not None:
                    host.phase = HOST_WAITING_SLOT
                    if not was_waiting or position != announced_position:
                        self.add_event(
                            drill,
                            "volume_slot_waiting",
                            f"{host.name} 日志 #{record.seq} 仍在等位（当前第 {position} 位）；"
                            f"UPS 剩余 {self.ups_remaining(drill):.2f}s。",
                            {
                                "host_id": host.id,
                                "seq": record.seq,
                                "queue_position": position,
                                "ups_remaining_seconds": round(
                                    self.ups_remaining(drill), 3
                                ),
                            },
                        )
                    was_waiting = True
                    announced_position = position
            acquire_task.result()  # 传播取消/异常
        except asyncio.CancelledError:
            if not acquire_task.done():
                acquire_task.cancel()
                await asyncio.gather(acquire_task, return_exceptions=True)
            record.slot_state = SLOT_FAILED
            record.write_error = "cancelled"
            record.slot_released_wall = now_iso()
            record.slot_release_reason = "cancelled"
            raise

        # 3) 拿到空位：从现在开始“占位”，UPS 是否已耗尽都不影响继续写。
        host.phase = HOST_WRITING_LOG
        record.slot_state = SLOT_WRITING
        record.slot_granted_wall = req.granted_wall
        record.slot_waited_seconds = round(req.wait_seconds(), 3)
        record.slot_ups_remaining_at_grant = round(self.ups_remaining(drill), 3)
        self.add_event(
            drill,
            "volume_slot_granted",
            f"{host.name} 日志 #{record.seq} 获得共享卷空位"
            f"（排队 {record.slot_waited_seconds:.2f}s，获准时 UPS 剩余 "
            f"{record.slot_ups_remaining_at_grant:.2f}s），开始落盘。",
            {
                "host_id": host.id,
                "seq": record.seq,
                "waited_seconds": record.slot_waited_seconds,
                "ups_remaining_seconds_at_grant": record.slot_ups_remaining_at_grant,
                "alive_at_grant": req.is_alive(),
            },
            elapsed=self._elapsed(drill),
        )

        # 4) 占位期间：按原设定的落盘延迟模拟写入耗时。
        #    注意：这里用 deadline 判断仅用于观测，绝不因 UPS 耗尽提前取消。
        try:
            await asyncio.sleep(record.flush_delay_seconds)
            path = await asyncio.to_thread(
                self.volume.append_record,
                drill.id,
                host.id,
                record.volume_record(drill.id),
            )
        except asyncio.CancelledError:
            await self.scheduler.release(req, reason="cancelled")
            record.slot_state = SLOT_FAILED
            record.write_error = "cancelled"
            record.slot_released_wall = now_iso()
            record.slot_release_reason = "cancelled"
            raise
        except Exception as exc:  # 真实写入失败也要腾位，并让本机剩余日志继续尝试
            held = await self.scheduler.release(req, reason="failed")
            record.slot_state = SLOT_FAILED
            record.write_error = repr(exc)
            record.slot_held_seconds = round(held, 3)
            record.slot_released_wall = now_iso()
            record.slot_release_reason = "failed"
            self.add_event(
                drill,
                "log_persist_failed",
                f"{host.name} 日志 #{record.seq} 落盘失败（已释放空位）：{exc!r}",
                {"host_id": host.id, "seq": record.seq, "error": repr(exc)},
            )
            return

        # 5) 真实写入成功：记录结果后才释放空位。
        held = await self.scheduler.release(req, reason="persisted")
        record.persisted = True
        record.persisted_wall = now_iso()
        record.elapsed_persisted = self._elapsed(drill)
        record.volume_path = str(path.relative_to(self.volume.root))
        record.slot_state = SLOT_PERSISTED
        record.slot_held_seconds = round(held, 3)
        record.slot_released_wall = now_iso()
        record.slot_release_reason = "persisted"
        self.add_event(
            drill,
            "log_persisted",
            f"{host.name} 日志 #{record.seq} 已落盘：{record.volume_path}"
            f"（占位 {held:.2f}s；其中排队等待 {record.slot_waited_seconds or 0.0:.2f}s）",
            {
                "host_id": host.id,
                "seq": record.seq,
                "path": record.volume_path,
                "message": record.message,
                "slot_held_seconds": round(held, 3),
                "ups_remaining_seconds": round(self.ups_remaining(drill), 3),
            },
            elapsed=record.elapsed_persisted,
        )

    async def _simulate_late_receipt(self, drill: Drill, host: HostState) -> None:
        """失联主机：等演练终判后，模拟一条姗姗来迟的关机回执。"""
        try:
            await drill.terminal_event.wait()
            await asyncio.sleep(drill.config.late_ack_delay_seconds)
            self._ingest_host_ack(drill, host, source="simulated_late_ack")
        except asyncio.CancelledError:
            raise

    def _ingest_host_ack(
        self, drill: Drill, host: HostState, *, source: str
    ) -> None:
        # 终判后的回执一律只记录、不改判、不触发后续指令。
        if drill.terminal:
            receipt = {
                "device_id": host.id,
                "device_name": host.name,
                "kind": "log_host",
                "source": source,
                "received_wall": now_iso(),
                "elapsed_seconds_since_outage": self._elapsed(drill),
                "verdict_at_receipt": drill.phase,
                "note": "演练已终判，迟到回执仅记录，不改变结论与设备确认状态。",
            }
            drill.late_receipts.append(receipt)
            self.add_event(
                drill,
                "late_ack_ignored",
                f"收到 {host.name} 的关机回执（来源 {source}），但演练已判定为 "
                f"{drill.phase}；该回执登记为迟到回执，不改判。",
                {"host_id": host.id, "receipt": receipt},
                elapsed=receipt["elapsed_seconds_since_outage"],
            )
            return

        host.phase = HOST_CONFIRMED
        host.confirmed_wall = now_iso()
        host.confirmed_elapsed = self._elapsed(drill)
        self.add_event(
            drill,
            "host_confirmed",
            f"{host.name} 已确认关机（断电后 t+{host.confirmed_elapsed:.2f}s）。",
            {
                "host_id": host.id,
                "confirmed_elapsed_seconds": host.confirmed_elapsed,
                "source": source,
            },
        )
        if all(h.phase == HOST_CONFIRMED for h in drill.hosts.values()):
            drill.all_hosts_confirmed_event.set()

    def _command_storage(self, drill: Drill) -> None:
        storage = drill.storage
        storage.phase = STORAGE_COMMANDED
        storage.command_wall = now_iso()
        storage.command_elapsed = self._elapsed(drill)
        self.add_event(
            drill,
            "storage_shutdown_command",
            "两台日志主机均已确认关机，闸门满足：下发共享存储停机指令。",
            {
                "storage_id": storage.id,
                "ack_delay_seconds": storage.ack_delay_seconds,
                "command_elapsed_seconds": storage.command_elapsed,
            },
            elapsed=storage.command_elapsed,
        )

    async def _storage_sequence(self, drill: Drill) -> None:
        try:
            await asyncio.sleep(drill.storage.ack_delay_seconds)
            self._ingest_storage_ack(drill)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.add_event(
                drill,
                "storage_sequence_error",
                f"存储收尾协程异常: {exc!r}",
                {"error": repr(exc)},
            )

    def _ingest_storage_ack(self, drill: Drill) -> None:
        storage = drill.storage
        if drill.terminal:
            receipt = {
                "device_id": storage.id,
                "device_name": storage.name,
                "kind": "shared_storage",
                "source": "storage_ack",
                "received_wall": now_iso(),
                "elapsed_seconds_since_outage": self._elapsed(drill),
                "verdict_at_receipt": drill.phase,
                "note": "演练已终判，存储迟到回执仅记录，不改判。",
            }
            drill.late_receipts.append(receipt)
            self.add_event(
                drill,
                "late_ack_ignored",
                f"收到 {storage.name} 的关机回执，但演练已判定为 {drill.phase}；"
                "迟到回执不改判。",
                {"receipt": receipt},
                elapsed=receipt["elapsed_seconds_since_outage"],
            )
            return

        storage.phase = STORAGE_CONFIRMED
        storage.confirmed_wall = now_iso()
        storage.confirmed_elapsed = self._elapsed(drill)
        drill.storage_confirmed_event.set()
        self.add_event(
            drill,
            "storage_confirmed",
            f"{storage.name} 已确认关机（断电后 t+{storage.confirmed_elapsed:.2f}s）。",
            {"confirmed_elapsed_seconds": storage.confirmed_elapsed},
        )
        self._finalize_success(drill)

    # ------------------------------------------------------------- 终判

    def _finalize_success(self, drill: Drill) -> None:
        if drill.terminal:
            return
        drill.phase = PHASE_SUCCEEDED
        drill.terminal = True
        drill.unconfirmed_devices = []
        remaining = self.ups_remaining(drill)
        drill.terminal_event.set()
        self.add_event(
            drill,
            "drill_succeeded",
            f"演练成功：两台日志主机与共享存储均在 UPS 供电耗尽前确认关机，"
            f"判胜时 UPS 尚余 {remaining:.2f}s。",
            {"ups_remaining_seconds": round(remaining, 3)},
        )

    def _finalize_failure(self, drill: Drill, *, reason: str) -> None:
        if drill.terminal:
            return
        drill.phase = PHASE_FAILED
        drill.terminal = True
        drill.failure_reason = reason
        unconfirmed: list[dict[str, Any]] = []
        for host in drill.hosts.values():
            if host.phase != HOST_CONFIRMED:
                if host.phase == HOST_ACCEPTING:
                    detail = "断电后未进入收尾（异常）"
                elif host.phase == HOST_DRAINING:
                    detail = "日志仍在落盘，尚未完成关机"
                elif host.phase == HOST_WAITING_SLOT:
                    queued = sum(1 for r in host.logs if r.slot_state == SLOT_QUEUED)
                    detail = f"日志仍在排队等共享卷落盘空位（{queued} 笔），尚未关机"
                elif host.phase == HOST_WRITING_LOG:
                    detail = "日志已获得落盘空位，正在写入（占位持续到写入结束），尚未关机"
                elif host.unreachable:
                    detail = "主机失联，供电窗口内未收到关机确认"
                else:
                    detail = "已下发关机指令，但 UPS 耗尽前未收到确认"
                unconfirmed.append(
                    {
                        "device_id": host.id,
                        "name": host.name,
                        "kind": "log_host",
                        "state": host.phase,
                        "detail": detail,
                        "waiting_slot_count": sum(
                            1 for r in host.logs if r.slot_state == SLOT_QUEUED
                        ),
                        "writing_count": sum(
                            1 for r in host.logs if r.slot_state == SLOT_WRITING
                        ),
                    }
                )
        storage = drill.storage
        if storage.phase != STORAGE_CONFIRMED:
            if storage.phase == STORAGE_IDLE:
                detail = "未下发存储停机指令：两台日志主机未全部确认关机"
            else:
                detail = "已下发存储停机指令，但 UPS 耗尽前未收到关机确认"
            unconfirmed.append(
                {
                    "device_id": storage.id,
                    "name": storage.name,
                    "kind": "shared_storage",
                    "state": storage.phase,
                    "detail": detail,
                }
            )
        drill.unconfirmed_devices = unconfirmed
        drill.terminal_event.set()
        names = "、".join(item["name"] for item in unconfirmed) or "无"
        self.add_event(
            drill,
            "drill_failed",
            f"UPS 供电耗尽，演练失败：{len(unconfirmed)} 台设备未确认关机（{names}）。"
            "此后不再下发停机指令；迟到回执只记录，不改判。",
            {
                "reason": reason,
                "unconfirmed_devices": unconfirmed,
                "ups_remaining_seconds": 0.0,
            },
            elapsed=drill.config.ups_remaining_seconds,
        )

    # ------------------------------------------------------------- 序列化/清理

    @staticmethod
    def _elapsed(drill: Drill) -> float | None:
        if drill.outage_mono is None:
            return None
        return round(time.monotonic() - drill.outage_mono, 3)

    def drill_dict(self, drill: Drill) -> dict[str, Any]:
        return {
            "id": drill.id,
            "phase": drill.phase,
            "terminal": drill.terminal,
            "failure_reason": drill.failure_reason,
            "created_wall": drill.created_wall,
            "outage_wall": drill.outage_wall,
            "deadline_wall": drill.deadline_wall,
            "config": drill.config.model_dump(),
            "ups": {
                "budget_seconds": drill.config.ups_remaining_seconds,
                "remaining_seconds": round(self.ups_remaining(drill), 3),
                "deadline_wall": drill.deadline_wall,
            },
            "elapsed_seconds_since_outage": self._elapsed(drill),
            "hosts": {hid: host.to_dict() for hid, host in drill.hosts.items()},
            "storage": drill.storage.to_dict(),
            "volume_slots": self.scheduler.snapshot(),
            "unconfirmed_devices": drill.unconfirmed_devices,
            "late_receipts": drill.late_receipts,
            "events": [event.to_dict() for event in drill.events],
        }

    async def aclose(self) -> None:
        """应用关闭时取消全部演练后台协程。"""
        tasks: list[asyncio.Task[Any]] = []
        for drill in self.drills.values():
            for task in (
                drill.orchestrator_task,
                drill.watchdog_task,
                drill.storage_task,
                *drill.host_tasks,
                *drill.late_tasks,
            ):
                if task is not None and not task.done():
                    tasks.append(task)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
