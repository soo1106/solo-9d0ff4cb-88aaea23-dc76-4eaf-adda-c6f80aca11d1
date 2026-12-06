#!/usr/bin/env python3
"""通过 HTTP API 试跑 UPS 停电停机演练（仅依赖 Python 标准库）。

完整走查真实 API 流程：
  创建演练(带参数) -> 向 h1/h2 提交日志 -> 触发断电 -> 轮询事件流
  -> 验证终判/未确认设备/迟到回执 -> 回读共享卷 JSONL -> 给出 PASS/FAIL。

用法：
  python3 scripts/api_drill.py normal [--base http://127.0.0.1:8000]
  python3 scripts/api_drill.py lost-contact
  python3 scripts/api_drill.py storage-timeout
  python3 scripts/api_drill.py slot-contention
  python3 scripts/api_drill.py all
也可用环境变量 API_BASE 指定地址。
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request
from typing import Any

DEFAULT_BASE = os.environ.get("API_BASE", "http://127.0.0.1:8000").rstrip("/")

SCENARIOS: dict[str, dict[str, Any]] = {
    "normal": {
        "title": "正常停机：双主机落盘+回执 → 存储确认 → UPS 内成功",
        "config": {
            "flush_delay_seconds": 0.3,
            "shutdown_ack_delay_seconds": 0.7,
            "storage_ack_delay_seconds": 0.7,
            "ups_remaining_seconds": 12.0,
            "late_ack_delay_seconds": 1.0,
            "hosts": {},
        },
        "logs": {
            "h1": [
                ("INFO", "计费系统日志 A-001：电费结算批次开始"),
                ("WARN", "计费系统日志 A-002：UPS 负载 62%"),
            ],
            "h2": [
                ("INFO", "网关访问日志 B-001：对账请求 200 OK"),
                ("ERROR", "网关访问日志 B-002：共享卷写入重试后成功"),
            ],
        },
        "expect_phase": "succeeded",
        "expect_unconfirmed": set(),
        "wait_late_seconds": 0.0,
    },
    "lost-contact": {
        "title": "失联超时：h2 失联，h1 照常收尾；闸门不开；UPS 耗尽判失败并列设备；迟到回执不改判",
        "config": {
            "flush_delay_seconds": 0.25,
            "shutdown_ack_delay_seconds": 0.6,
            "storage_ack_delay_seconds": 0.6,
            "ups_remaining_seconds": 4.0,
            "late_ack_delay_seconds": 1.0,
            "hosts": {"h2": {"unreachable": True}},
        },
        "logs": {
            "h1": [
                ("INFO", "h1 日志 C-001：核心库增量备份完成"),
                ("INFO", "h1 日志 C-002：已等待共享卷落盘队列清空"),
            ],
            "h2": [
                ("INFO", "h2 日志 D-001：采集缓存 128 条待写"),
                ("WARN", "h2 日志 D-002：管理通道心跳丢失（模拟失联）"),
            ],
        },
        "expect_phase": "failed",
        "expect_unconfirmed": {"h2", "storage"},
        "wait_late_seconds": 4.0,
    },
    "storage-timeout": {
        "title": "存储超时：主机全确认，存储回执慢于 UPS → 仅存储未确认",
        "config": {
            "flush_delay_seconds": 0.08,
            "shutdown_ack_delay_seconds": 0.15,
            "storage_ack_delay_seconds": 2.5,
            "ups_remaining_seconds": 1.0,
            "late_ack_delay_seconds": 0.4,
            "hosts": {},
        },
        "logs": {
            "h1": [("INFO", "h1 日志 E-001：快速收尾")],
            "h2": [("INFO", "h2 日志 E-001：快速收尾")],
        },
        "expect_phase": "failed",
        "expect_unconfirmed": {"storage"},
        "wait_late_seconds": 2.0,
    },
}


def call(method: str, path: str, body: dict[str, Any] | None = None,
         base: str = DEFAULT_BASE, timeout: float = 10.0) -> tuple[int, Any]:
    data = None
    headers = {"Accept": "application/json"}
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json; charset=utf-8"
    req = urllib.request.Request(base + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", "replace")
        try:
            return exc.code, json.loads(raw)
        except json.JSONDecodeError:
            return exc.code, {"raw": raw}


def line(char: str = "=", n: int = 78) -> None:
    print(char * n)


def print_event(ev: dict[str, Any]) -> None:
    elapsed = ev.get("elapsed_seconds_since_outage")
    t = "  --  " if elapsed is None else f"t+{elapsed:5.2f}s"
    print(f"  {t}  [{ev['type']:<26}] {ev['message']}")


class Printer:
    def __init__(self) -> None:
        self.seen = 0

    def pump(self, did: str, base: str) -> dict[str, Any] | None:
        status, drill = call("GET", f"/api/drills/{did}", base=base)
        if status != 200:
            print(f"  !! 查询演练状态失败: HTTP {status} {drill}")
            return None
        for ev in drill["events"][self.seen:]:
            print_event(ev)
        self.seen = len(drill["events"])
        return drill


def run_scenario(name: str, base: str) -> bool:
    spec = SCENARIOS[name]
    line()
    print(f"场景: {name} — {spec['title']}")
    print(f"地址: {base}")
    line("-")

    status, health = call("GET", "/healthz", base=base)
    if status != 200:
        print(f"[FATAL] API 不可达: HTTP {status}，请先启动服务（docker compose up 或 uvicorn）")
        return False
    print(f"[1/6] 健康检查 OK: {health}")

    status, drill = call("POST", "/api/drills", spec["config"], base=base)
    if status != 200:
        print(f"[FATAL] 创建演练失败 HTTP {status}: {drill}")
        return False
    did = drill["id"]
    print(f"[2/6] 创建演练 {did}，参数: "
          f"flush={spec['config']['flush_delay_seconds']}s "
          f"host_ack={spec['config']['shutdown_ack_delay_seconds']}s "
          f"storage_ack={spec['config']['storage_ack_delay_seconds']}s "
          f"ups={spec['config']['ups_remaining_seconds']}s "
          f"hosts={json.dumps(spec['config']['hosts'], ensure_ascii=False)}")

    total_logs = 0
    for host_id, entries in spec["logs"].items():
        for level, message in entries:
            status, resp = call(
                "POST", f"/api/drills/{did}/hosts/{host_id}/logs",
                {"message": message, "level": level}, base=base,
            )
            if status != 202:
                print(f"[FATAL] 提交日志到 {host_id} 失败 HTTP {status}: {resp}")
                return False
            total_logs += 1
            print(f"[3/6] {host_id} 受理 #{resp['log']['seq']} [{level}] {message}")

    status, _ = call("POST", f"/api/drills/{did}/power-outage", base=base)
    if status != 200:
        print(f"[FATAL] 触发断电失败 HTTP {status}")
        return False
    print("[4/6] 已触发断电，开始轮询事件流 …")

    printer = Printer()
    drill = None
    deadline = time.time() + 30.0
    while time.time() < deadline:
        drill = printer.pump(did, base)
        if drill is not None and drill["terminal"]:
            break
        time.sleep(0.15)
    if drill is None or not drill.get("terminal"):
        print("[FATAL] 30s 内演练未进入终态")
        return False

    # 断电后/终态后提交日志必须被拒（409）。
    status, rejected = call(
        "POST", f"/api/drills/{did}/hosts/h1/logs",
        {"message": "断电后的新日志应被拒收"}, base=base,
    )
    code = (rejected.get("error") or {}).get("code")
    print(f"[5/6] 断电后提交日志 → HTTP {status} code={code} "
          f"（预期 409 LOG_REJECTED_POWER_LOST）")
    rejection_ok = status == 409 and code == "LOG_REJECTED_POWER_LOST"

    # 等待迟到回执出现（失联场景），并确认终判不变。
    late_ok = True
    if spec["wait_late_seconds"] > 0:
        late_deadline = time.time() + spec["wait_late_seconds"] + 3.0
        while time.time() < late_deadline:
            drill = printer.pump(did, base)
            if drill and drill["late_receipts"]:
                break
            time.sleep(0.2)
        drill = printer.pump(did, base) or drill
        print(f"      迟到回执 {len(drill.get('late_receipts', []))} 条: "
              f"{[r['device_id'] for r in drill.get('late_receipts', [])]}")
        late_ok = bool(drill.get("late_receipts")) and drill["phase"] == spec["expect_phase"]

    # 回读共享卷实际落盘日志。
    status, volume = call("GET", f"/api/drills/{did}/volume/logs", base=base)
    print(f"[6/6] 共享卷回读 HTTP {status}: root={volume.get('volume_root')} "
          f"files={volume.get('file_count')} records={volume.get('record_count')}")
    for f in volume.get("files", []):
        print(f"      📄 {f['path']}  ({f['record_count']} 条, {f['size_bytes']} B)")
        for rec in f["records"]:
            print(f"         - #{rec.get('seq')} [{rec.get('level')}] {rec.get('message')}")
    volume_ok = status == 200 and volume.get("record_count") == total_logs

    # 判定核对。
    got_ids = {u["device_id"] for u in drill["unconfirmed_devices"]}
    phase_ok = drill["phase"] == spec["expect_phase"]
    unconf_ok = got_ids == spec["expect_unconfirmed"]
    h1_ok = drill["hosts"]["h1"]["phase"] == "confirmed"
    if name == "lost-contact":
        h2_ok = drill["hosts"]["h2"]["phase"] != "confirmed"
        storage_gate_ok = drill["storage"]["phase"] == "idle"
    elif name == "storage-timeout":
        h2_ok = drill["hosts"]["h2"]["phase"] == "confirmed"
        storage_gate_ok = drill["storage"]["phase"] == "commanded"
    else:
        h2_ok = drill["hosts"]["h2"]["phase"] == "confirmed"
        storage_gate_ok = drill["storage"]["phase"] == "confirmed"

    line("-")
    print(f"终态 phase={drill['phase']}（预期 {spec['expect_phase']}） -> {'OK' if phase_ok else 'FAIL'}")
    print(f"未确认设备={sorted(got_ids)}（预期 {sorted(spec['expect_unconfirmed'])}） "
          f"-> {'OK' if unconf_ok else 'FAIL'}")
    print(f"h1 收尾确认 -> {'OK' if h1_ok else 'FAIL'}；h2 -> {'OK' if h2_ok else 'FAIL'}；"
          f"存储状态={drill['storage']['phase']} -> {'OK' if storage_gate_ok else 'FAIL'}")
    print(f"断电后拒新日志 -> {'OK' if rejection_ok else 'FAIL'}；"
          f"共享卷记录数={volume.get('record_count')}/{total_logs} -> {'OK' if volume_ok else 'FAIL'}；"
          f"迟到回执规则 -> {'OK' if late_ok else 'FAIL（本场景无迟到回执等待则视为 OK）' if spec['wait_late_seconds'] == 0 else 'FAIL'}")

    checks = [phase_ok, unconf_ok, h1_ok, h2_ok, storage_gate_ok, rejection_ok, volume_ok]
    if spec["wait_late_seconds"] > 0:
        checks.append(late_ok)
    passed = all(checks)
    line("=")
    print(f"场景 {name}: {'✅ PASS' if passed else '❌ FAIL'}")
    line("=")
    return passed


def run_slot_contention(base: str) -> bool:
    """多场演练共用共享卷：容量 2、EDF 优先、UPS 耗尽不腾位、超时日志仍写。"""
    line()
    print("场景: slot-contention — 多场演练共用共享卷（2 个落盘空位）")
    print(f"地址: {base}")
    line("-")
    status, health = call("GET", "/healthz", base=base)
    if status != 200:
        print(f"[FATAL] API 不可达: HTTP {status}，请先启动服务")
        return False
    print(f"[1/5] 健康检查 OK: {health}")

    status, started = call("POST", "/api/scenarios/slot-contention/run", base=base)
    if status != 200:
        print(f"[FATAL] 启动多场演练失败 HTTP {status}: {started}")
        return False
    drills = started["drills"]
    print(f"[2/5] 已启动 {len(drills)} 场演练（共用同一共享卷）:")
    for item in drills:
        print(f"      {item['id']}  {item['label']}  UPS={item['ups_remaining_seconds']}s "
              f"flush={item['flush_delay_seconds']}s logs={item['accepted_log_count']}")

    max_active = 0
    max_expired = 0
    saw_expired_writing = False
    samples = []
    snap: dict[str, Any] = {}
    deadline = time.time() + 30.0
    finals: dict[str, Any] = {}
    while time.time() < deadline:
        status, snap = call("GET", "/api/volume/slots", base=base)
        snap = snap if isinstance(snap, dict) else {}
        if status == 200:
            max_active = max(max_active, snap["active_count"])
            expired_active = sum(
                1 for item in snap["active"] if item.get("granted_while_expired")
            )
            max_expired = max(max_expired, expired_active)
            if expired_active:
                saw_expired_writing = True
            samples.append(snap)
        alive = True
        for item in drills:
            status, d = call("GET", f"/api/drills/{item['id']}", base=base)
            if status == 200 and d["terminal"]:
                finals[item["id"]] = d
            else:
                alive = False
        if alive and not snap.get("pending_count") and not snap.get("active_count"):
            break
        time.sleep(0.1)
    print(f"[3/5] 空位采样 {len(samples)} 次：在写峰值 {max_active}/2，"
          f"超时日志同时占位峰值 {max_expired}（要求 ≤ 1），"
          f"观察到超时日志占用空位 {saw_expired_writing}")

    if len(finals) < len(drills):
        print(f"[FATAL] 30s 内未全部终态，已终态 {len(finals)}/{len(drills)}")
        return False
    print("[4/5] 各场终态与排队/落盘情况:")
    ok_all = True
    for item in drills:
        d = finals[item["id"]]
        label = item["label"]
        persisted = sum(h["persisted_log_count"] for h in d["hosts"].values())
        accepted = sum(h["accepted_log_count"] for h in d["hosts"].values())
        waited = sum(
            r["slot"]["waited_seconds"] or 0.0
            for h in d["hosts"].values() for r in h["logs"]
        )
        slot_grant = [
            r["slot"]["ups_remaining_seconds_at_grant"]
            for h in d["hosts"].values() for r in h["logs"]
            if r["slot"].get("ups_remaining_seconds_at_grant") is not None
        ]
        print(f"      {d['id']}  {label}")
        print(f"        phase={d['phase']:<9} 落盘 {persisted}/{accepted} 条  "
              f"累计排队 {waited:.2f}s  获准时 UPS 剩余(min)="
              f"{min(slot_grant) if slot_grant else '-'}")
        ok_all &= persisted == accepted

    # 短窗口演练：获准空位时 UPS 已接近耗尽、且在供电耗尽之后仍有日志落盘。
    short = next((finals[i["id"]] for i in drills if i["label"].startswith("short")), None)
    expired = next((finals[i["id"]] for i in drills if i["label"].startswith("expired")), None)
    short_ok = False
    if short is not None:
        grants = [
            (r["slot"]["waited_seconds"] or 0.0,
             r["slot"]["ups_remaining_seconds_at_grant"])
            for h in short["hosts"].values() for r in h["logs"]
        ]
        late = [
            e for e in short["events"]
            if e["type"] == "log_persisted"
            and (e["elapsed_seconds_since_outage"] or 0) > short["config"]["ups_remaining_seconds"]
        ]
        short_ok = bool(grants) and min(g[1] for g in grants) < 0.2 and bool(late)
        print(f"      短窗口: 排队 {min(g[0] for g in grants):.2f}s 后获位，"
              f"获位时 UPS 剩余 {min(g[1] for g in grants):.2f}s，"
              f"供电耗尽后仍落盘 {len(late)} 条 -> "
              f"{'OK' if short_ok else 'FAIL'}")
    expired_ok = False
    if expired is not None:
        persisted = sum(h["persisted_log_count"] for h in expired["hosts"].values())
        accepted = sum(h["accepted_log_count"] for h in expired["hosts"].values())
        expired_ok = (
            expired["phase"] == "failed"
            and persisted == accepted
            and len(samples) > 0
            and max_expired == 1
        )
        print(f"      超时场: 排到超时后仍获位并写完 {persisted}/{accepted} 条，"
              f"同时占位≤1 -> {'OK' if expired_ok else 'FAIL'}")

    # 卷上核对：每场都写了各自的 JSONL 文件。
    status, files = call("GET", "/api/volume/files", base=base)
    volume_ok = status == 200
    for item in drills:
        status, vd = call("GET", f"/api/drills/{item['id']}/volume/logs", base=base)
        volume_ok &= status == 200 and vd["record_count"] == item["accepted_log_count"]
    print(f"[5/5] 共享卷回读：{len(files.get('files', []))} 个文件；每个演练记录数核对 -> "
          f"{'OK' if volume_ok else 'FAIL'}")

    capacity_ok = max_active == 2 and all(s["capacity"] == 2 for s in samples)
    print(f"      容量限制: 同时在写峰值 {max_active}/2 -> {'OK' if capacity_ok else 'FAIL'}；"
          f"排队时间计入 UPS 时限（短窗口获位时已近耗尽）-> "
          f"{'OK' if short_ok else 'FAIL'}")

    passed = all([capacity_ok, short_ok, expired_ok, ok_all, volume_ok])
    line("=")
    print(f"场景 slot-contention: {'✅ PASS' if passed else '❌ FAIL'}")
    line("=")
    return passed


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="UPS 停机演练 API 试跑脚本")
    parser.add_argument(
        "scenario",
        choices=[*SCENARIOS, "slot-contention", "all"],
        help="场景名或 all",
    )
    parser.add_argument("--base", default=DEFAULT_BASE, help="API 基址（默认 $API_BASE 或 127.0.0.1:8000）")
    args = parser.parse_args(argv)

    names = list(SCENARIOS) if args.scenario == "all" else [args.scenario]
    results: list[tuple[str, bool]] = []
    for name in names:
        if name == "slot-contention":
            results.append((name, run_slot_contention(args.base)))
        else:
            results.append((name, run_scenario(name, args.base)))
    print("\n汇总:")
    for name, ok in results:
        print(f"  {'PASS' if ok else 'FAIL'}  {name}")
    return 0 if all(ok for _, ok in results) else 1


if __name__ == "__main__":
    sys.exit(main())
