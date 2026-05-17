#!/usr/bin/env python3
"""
Nexmark Q4 StateOperationMetrics 日志解析与汇总工具。

用法：
    python3 tm_metrics_summary.py [--containers C1,C2] [--tm-instance N]

示例：
    # 解析所有 TM 的最新快照
    python3 tm_metrics_summary.py

    # 只解析 container1 (TM0-3) 的数据
    python3 tm_metrics_summary.py --containers c1

    # 只解析 TM12 实例（即第12个 TM，parallelism=16 中最后一个 subtask）
    python3 tm_metrics_summary.py --tm-instance 12
"""

import subprocess
import re
import argparse
import sys
from typing import Optional


TM_CONTAINERS = {
    "c1": "omnistatestore_taskmanager_001_1",
    "c2": "omnistatestore_taskmanager_002_1",
}

DEFAULT_TM_INSTANCES = list(range(16))

LOG_DIR = "/root/flink-1.16.3/log"


def parse_snapshot(line: str) -> Optional[dict]:
    """从一行日志中解析 StateOpMetrics snapshot。"""
    if "StateOpMetrics snapshot" not in line:
        return None

    result = {}

    def get(key):
        pattern = rf'(?<![a-zA-Z]){key}=(\d+)'
        m = re.search(pattern, line)
        return int(m.group(1)) if m else 0

    # 新格式（有时间数据：totalTimeMs, vsReadTimeMs 等）
    result["totalOps"]      = get("totalOps")
    result["totalTimeMs"]   = get("totalTimeMs")
    result["vsRead"]         = get("vsRead")
    result["vsReadTimeMs"]   = get("vsReadTimeMs")
    result["vsWrite"]        = get("vsWrite")
    result["vsWriteTimeMs"]  = get("vsWriteTimeMs")
    result["vsDelete"]       = get("vsDelete")
    result["vsDeleteTimeMs"] = get("vsDeleteTimeMs")
    result["msRangeQ"]       = get("msRangeQ")
    result["msRangeQTimeMs"] = get("msRangeQTimeMs")
    result["msMerge"]        = get("msMerge")
    result["msMergeTimeMs"]  = get("msMergeTimeMs")
    result["msRead"]         = get("msRead")
    result["msReadTimeMs"]   = get("msReadTimeMs")
    result["msWrite"]        = get("msWrite")
    result["msWriteTimeMs"]  = get("msWriteTimeMs")
    result["msDelete"]       = get("msDelete")
    result["msDeleteTimeMs"] = get("msDeleteTimeMs")
    result["lsRead"]         = get("lsRead")
    result["lsReadTimeMs"]   = get("lsReadTimeMs")
    result["lsWrite"]        = get("lsWrite")
    result["lsWriteTimeMs"]   = get("lsWriteTimeMs")
    result["lsDelete"]       = get("lsDelete")
    result["lsDeleteTimeMs"] = get("lsDeleteTimeMs")
    result["pqPoll"]         = get("pqPoll")
    result["pqPollTimeMs"]   = get("pqPollTimeMs")
    result["pqAdd"]          = get("pqAdd")
    result["pqAddTimeMs"]    = get("pqAddTimeMs")
    result["pqRemove"]       = get("pqRemove")
    result["pqRemoveTimeMs"] = get("pqRemoveTimeMs")

    # 旧格式（无时间数据）
    if result["totalOps"] == 0:
        result["totalOps"]    = get("reads") + get("writes") + get("deletes")
        result["vsRead"]      = get("vsRead")
        result["vsWrite"]      = get("vsWrite")
        result["vsDelete"]     = get("vsDelete")
        result["msRangeQ"]     = get("msRangeQ")
        result["msMerge"]      = get("msMerge")
        result["msRead"]       = get("msRead")
        result["msWrite"]      = get("msWrite")
        result["msDelete"]     = get("msDelete")
        result["lsRead"]       = get("lsRead")
        result["lsWrite"]      = get("lsWrite")

    result["is_new_format"] = result["totalTimeMs"] > 0
    return result


def get_latest_snapshot_from_container(container: str, tm_idx: int) -> Optional[dict]:
    """从指定容器的指定 TM 日志中获取最新快照。"""
    log_pattern = f"{LOG_DIR}/flink--taskexecutor-{tm_idx}-*.log"
    cmd = [
        "docker", "exec", container,
        "bash", "-c",
        f"grep 'StateOpMetrics snapshot' {log_pattern} 2>/dev/null | tail -1"
    ]
    try:
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=10)
        if result.returncode == 0 and result.stdout.strip():
            return parse_snapshot(result.stdout.strip())
    except (subprocess.TimeoutExpired, Exception):
        pass
    return None


def get_all_snapshots(containers: list, tm_instances: list) -> list:
    """从所有容器和 TM 实例收集快照。"""
    snapshots = []
    for c_key, c_name in TM_CONTAINERS.items():
        if c_key not in containers:
            continue
        for tm_idx in tm_instances:
            snap = get_latest_snapshot_from_container(c_name, tm_idx)
            if snap:
                snapshots.append((f"TM{tm_idx}({c_key})", snap))
    return snapshots


def get_latest_snapshot_from_fresh_logs(container: str, c_key: str) -> list:
    """从容器中收集所有 TM 日志的最新快照，按日志行时间戳降序排列。

    返回 (name, snap) 列表，优先取最近运行结果的快照（时间戳最新）。
    """
    # 找出所有 TM 日志文件
    cmd = [
        "docker", "exec", container, "bash", "-c",
        f"find {LOG_DIR}/flink--taskexecutor-*.log 2>/dev/null"
    ]
    try:
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=15)
        if result.returncode != 0:
            return []
        log_files = [f.strip() for f in result.stdout.strip().split("\n") if f.strip() and f.strip().endswith(".log")]
    except Exception:
        return []

    snapshots = []
    for log_file in log_files:
        m = re.search(r"flink--taskexecutor-(\d+)-", log_file)
        if not m:
            continue
        tm_idx = int(m.group(1))

        cmd2 = [
            "docker", "exec", container, "bash", "-c",
            f"grep 'StateOpMetrics snapshot' '{log_file}' 2>/dev/null | tail -1"
        ]
        try:
            r2 = subprocess.run(cmd2, capture_output=True, text=True, timeout=10)
            if r2.returncode == 0 and r2.stdout.strip():
                last_line = r2.stdout.strip()
                snap = parse_snapshot(last_line)
                if snap:
                    # 从日志行中提取时间戳，格式: "2026-05-18 00:43:26,985"
                    ts_match = re.match(r"(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})", last_line)
                    ts = ts_match.group(1) if ts_match else "1970-01-01 00:00:00"
                    snapshots.append((f"TM{tm_idx}({c_key})", snap, ts))
        except Exception:
            pass

    # 按日志行时间戳降序排列（最近的运行结果排在前面）
    snapshots.sort(key=lambda x: x[2], reverse=True)
    return [(n, s) for n, s, _ in snapshots]


def format_nanos(ns: int) -> str:
    """将纳秒数格式化为可读字符串（自动选择最佳单位）。"""
    if ns < 0:
        return "0"
    ns = abs(ns)
    if ns < 1000:
        return f"{ns}ns"
    elif ns < 1_000_000:
        return f"{ns/1000:.2f}us"
    elif ns < 1_000_000_000:
        return f"{ns/1_000_000:.2f}ms"
    else:
        return f"{ns/1_000_000_000:.2f}s"


def format_count(n: int) -> str:
    """将数字格式化为带千位分隔符的可读字符串。"""
    return f"{n:,}"


def summarize(snapshots: list, query_name: str = "Q4", events_num: int = 50_000_000,
              query_time_s: float = 0):
    """打印汇总报告。"""
    if not snapshots:
        print("No snapshots found.")
        return

    keys = ["totalOps", "totalTimeMs", "vsRead", "vsReadTimeMs",
            "vsWrite", "vsWriteTimeMs", "vsDelete", "vsDeleteTimeMs",
            "msRangeQ", "msRangeQTimeMs", "msMerge", "msMergeTimeMs",
            "msRead", "msReadTimeMs", "msWrite", "msWriteTimeMs",
            "msDelete", "msDeleteTimeMs"]

    # 全局聚合：新格式快照参与，旧格式不参与
    new_snaps  = [(n, s) for n, s in snapshots if s.get("is_new_format", False)]
    old_snaps  = [(n, s) for n, s in snapshots if not s.get("is_new_format", False)]
    has_new    = bool(new_snaps)
    is_new     = has_new
    n_tm       = len(snapshots)

    totals = {}
    for k in keys:
        totals[k] = sum(snap.get(k, 0) for _, snap in new_snaps)

    total_ops  = totals["totalOps"]
    total_time = totals["totalTimeMs"]

    print(f"\n{'='*80}")
    print(f"  Nexmark {query_name} StateOperationMetrics 汇总报告")
    print(f"{'='*80}")
    print(f"  TM 数量: {n_tm}   新格式: {len(new_snaps)} / 旧格式: {len(old_snaps)}   快照来源: {[name for name, _ in new_snaps or old_snaps]}")
    if events_num:
        print(f"  Event 数: {format_count(events_num)}")
    if query_time_s:
        print(f"  Nexmark 报告耗时: {query_time_s:.1f}s")
    print(f"  日志格式: {'新格式（含时间数据）' if is_new else '旧格式（仅次数）'}")
    print(f"{'='*80}")

    if is_new:
        # ========== 新格式：完整汇总表 ==========
        print(f"\n{'【全局汇总】(所有 TM 合计)'}")
        print(f"{'':15} {'次数':>14} {'占比':>8} {'时间(ms)':>14} {'占比':>8} {'单次耗时':>12}")
        print(f"{'':15} {'-'*14} {'-'*8} {'-'*14} {'-'*8} {'-'*12}")

        def row(label, count, time_ms):
            pct_c = count / total_ops * 100 if total_ops else 0
            pct_t = time_ms / total_time * 100 if total_time else 0
            avg   = (time_ms * 1000 / count) if count else 0
            avg_str = format_nanos(int(avg * 1000)) if avg else "N/A"
            return (f"  {label:<13} {format_count(count):>14} {pct_c:>7.2f}% "
                    f"{format_count(time_ms):>14} {pct_t:>7.2f}% {avg_str:>12}")

        print(row("totalOps", total_ops, total_time))
        print(row("vsRead",   totals["vsRead"],      totals["vsReadTimeMs"]))
        print(row("vsWrite",  totals["vsWrite"],     totals["vsWriteTimeMs"]))
        print(row("vsDelete", totals["vsDelete"],     totals["vsDeleteTimeMs"]))
        print(row("msRangeQ", totals["msRangeQ"],    totals["msRangeQTimeMs"]))
        print(row("msMerge",  totals["msMerge"],     totals["msMergeTimeMs"]))
        print(row("msRead",   totals["msRead"],       totals["msReadTimeMs"]))
        print(row("msWrite",  totals["msWrite"],      totals["msWriteTimeMs"]))
        print(row("msDelete", totals["msDelete"],    totals["msDeleteTimeMs"]))

        # 时间占比热力图
        print(f"\n{'【时间占比分析】'}")
        print(f"  {'操作类型':15} {'次数占比':>10} {'时间占比':>10} {'单次耗时':>12}  {'评估':<20}")
        print(f"  {'-'*15} {'-'*10} {'-'*10} {'-'*12} {'-'*20}")

        def analyze(label, count, time_ms):
            pct_c = count / total_ops * 100 if total_ops else 0
            pct_t = time_ms / total_time * 100 if total_time else 0
            avg   = (time_ms * 1000 / count) if count else 0
            avg_str = format_nanos(int(avg * 1000)) if avg else "N/A"
            diff = pct_t - pct_c
            if diff > 5:
                verdict = f"⚠ 时间>次数 {diff:+.1f}%"
            elif diff < -5:
                verdict = f"✓ 时间<次数 {diff:+.1f}%"
            else:
                verdict = f"≈ 吻合 {diff:+.1f}%"
            return (f"  {label:<15} {pct_c:>9.2f}% {pct_t:>9.2f}% {avg_str:>12}  {verdict:<20}")

        print(analyze("vsRead",   totals["vsRead"],   totals["vsReadTimeMs"]))
        print(analyze("vsWrite",  totals["vsWrite"],  totals["vsWriteTimeMs"]))
        print(analyze("msRangeQ", totals["msRangeQ"], totals["msRangeQTimeMs"]))
        print(analyze("msMerge",  totals["msMerge"],  totals["msMergeTimeMs"]))
        print(analyze("msRead",   totals["msRead"],   totals["msReadTimeMs"]))
        print(analyze("msWrite",  totals["msWrite"],  totals["msWriteTimeMs"]))

        # 全系统吞吐
        if total_time > 0:
            ops_per_sec = total_ops / (total_time / 1000)
            print(f"\n  全系统 State 操作吞吐: {ops_per_sec:,.0f} ops/s")

    else:
        # ========== 旧格式 ==========
        print(f"\n{'【全局汇总】(旧格式，仅次数统计)'}")
        print(f"{'':15} {'次数':>14} {'占比':>8}")
        print(f"  {'-'*13} {'-'*14} {'-'*8}")
        for k, label in [
            ("vsRead", "vsRead"), ("vsWrite", "vsWrite"),
            ("msRangeQ", "msRangeQ"), ("msMerge", "msMerge"),
        ]:
            v = totals[k]
            pct = v / total_ops * 100 if total_ops else 0
            print(f"  {label:<13} {format_count(v):>14} {pct:>7.2f}%")

    # ========== 各 TM 明细 ==========
    display_snaps = new_snaps if is_new else old_snaps
    print(f"\n{'【各 TM 明细】'}")
    print(f"  {'TM':12} {'totalOps':>14} {'totalTime(s)':>14} {'vsRead':>12} {'msRangeQ':>12} {'msMerge':>12}")
    print(f"  {'-'*12} {'-'*14} {'-'*14} {'-'*12} {'-'*12} {'-'*12}")
    for name, snap in display_snaps:
        d = snap
        t_ops = d["totalOps"]
        t_ms  = d["totalTimeMs"]
        if is_new:
            print(f"  {name:<12} {format_count(t_ops):>14} {t_ms/1000:>13.1f}s "
                  f"{format_count(d['vsRead']):>12} {format_count(d['msRangeQ']):>12} {format_count(d['msMerge']):>12}")
        else:
            print(f"  {name:<12} {format_count(t_ops):>14} {'N/A':>14} "
                  f"{format_count(d['vsRead']):>12} {format_count(d['msRangeQ']):>12} {format_count(d['msMerge']):>12}")

    # 平均每 TM
    denom = len(new_snaps) if is_new else len(old_snaps)
    if display_snaps:
        print(f"\n  每 TM 平均 totalOps: {format_count(total_ops // max(1, denom))}")

    print(f"\n{'='*80}\n")


def main():
    parser = argparse.ArgumentParser(
        description="解析 Nexmark TM 日志中的 StateOperationMetrics 并输出汇总报告"
    )
    parser.add_argument(
        "--containers", "-c",
        default="c1,c2",
        help="容器列表，逗号分隔，可选值: c1, c2 (默认: c1,c2)"
    )
    parser.add_argument(
        "--tm-instance", "-t",
        type=int, default=None,
        help="只解析指定的 TM 实例编号（如 12 表示 TM12）。默认解析所有 0-15。"
    )
    parser.add_argument(
        "--query", "-q",
        default="Q4",
        help="Query 名称（用于报告标题，默认: Q4）"
    )
    parser.add_argument(
        "--events", "-e",
        type=int, default=50_000_000,
        help="Event 总数（用于报告，默认: 50000000）"
    )
    parser.add_argument(
        "--time", "-T",
        type=float, default=0,
        help="Nexmark 报告的作业耗时（秒），填入报告中"
    )
    parser.add_argument(
        "--fresh-only", "-f",
        action="store_true",
        help="只分析最近修改的日志文件（默认: 60分钟内），过滤掉历史运行残留"
    )
    parser.add_argument(
        "--top", "-n",
        type=int, default=0,
        help="只取 totalOps 最高的 N 个 TM（如 -n 8 只看 8 个活跃 TM，默认: 全部）"
    )
    args = parser.parse_args()

    containers = [c.strip() for c in args.containers.split(",")]

    if args.fresh_only:
        # 用日志内容时间戳排序（--fresh-only 已在 get_latest_snapshot_from_fresh_logs 中排好）
        all_snapshots = []
        for c_key, c_name in TM_CONTAINERS.items():
            if c_key in containers:
                all_snapshots.extend(get_latest_snapshot_from_fresh_logs(c_name, c_key))
        all_snapshots.sort(key=lambda x: x[1].get("totalOps", 0), reverse=True)
        snapshots = all_snapshots[:args.top] if args.top > 0 else all_snapshots
    else:
        if args.tm_instance is not None:
            # 根据 TM 实例号判断容器: 0-7 → c1, 8-15 → c2
            container_key = "c1" if args.tm_instance < 8 else "c2"
            c_name = TM_CONTAINERS[container_key]
            snap = get_latest_snapshot_from_container(c_name, args.tm_instance)
            snapshots = [(f"TM{args.tm_instance}({container_key})", snap)] if snap else []
        else:
            snapshots = get_all_snapshots(containers, DEFAULT_TM_INSTANCES)
            snapshots.sort(key=lambda x: x[1].get("totalOps", 0), reverse=True)
            snapshots = snapshots[:args.top] if args.top > 0 else snapshots

    summarize(snapshots, query_name=args.query,
              events_num=args.events, query_time_s=args.time)


if __name__ == "__main__":
    main()
