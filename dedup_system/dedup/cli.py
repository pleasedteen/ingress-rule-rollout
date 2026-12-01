"""运维 CLI：规则、发布计划、暂停/恢复/回退、进度查询。

短命命令，直接操作共享 SQLite；推进动作同时触发一次 tick，
因此即使发布器暂时不在运行，命令本身也能推进可推进的状态
（需要入口回填的切换仍会等待入口进程）。
"""
from __future__ import annotations

import json
import sys
from typing import Any

from . import accounting as acct
from . import coordinator as co
from . import db as dbmod
from . import store


def _print(obj: Any) -> None:
    print(json.dumps(obj, ensure_ascii=False, indent=2, sort_keys=True))


def _load_batches(path: str) -> list[list[str]]:
    with open(path, encoding="utf-8") as fh:
        batches = json.load(fh)
    if not isinstance(batches, list) or not batches or not all(
        isinstance(b, list) and b and all(isinstance(x, str) for x in b)
        for b in batches
    ):
        raise ValueError("批次文件必须是非空列表的列表，如 [[\"e1\"],[\"e2\",\"e3\"]]")
    return batches


def _fmt_ts(ts: float | None) -> str:
    import datetime
    if ts is None:
        return "-"
    return datetime.datetime.fromtimestamp(ts).strftime("%H:%M:%S.%f")[:-3]


def _print_ledger(ledger: dict) -> None:
    """按计划编号打印各入口实际切换/回退段的接纳数与判重数（人类可读）。"""
    print(f"计划 {ledger['plan_id']}  状态={ledger['state']}  "
          f"目标规则={ledger['target_rule']}")
    print(f"批次={json.dumps(ledger['batches'], ensure_ascii=False)}")
    if not ledger["entries"]:
        print("  （该计划没有任何实际阶段段：无入口发生实际版本变更）")
        return
    header = f"  {'入口':<6}{'阶段':<9}{'规则':<6}{'接纳数':>8}{'判重数':>8}" \
             f"  {'段区间':<16}{'状态'}"
    print(header)
    for entry_id in sorted(ledger["entries"]):
        for seg in (ledger["entries"][entry_id]["switch"]
                    + ledger["entries"][entry_id]["rollback"]):
            span = f"{_fmt_ts(seg['started_at'])}~{_fmt_ts(seg['ended_at'])}"
            print(f"  {entry_id:<6}{seg['phase_kind']:<9}"
                  f"{seg['rule_version']:<6}{seg['accepted']:>8}"
                  f"{seg['duplicate']:>8}  {span:<16}"
                  f"{'已结清' if seg['settled'] else '未结清'}")
    t = ledger["totals"]
    print(f"  合计 SWITCH  : 接纳 {t['switch']['accepted']}，"
          f"判重 {t['switch']['duplicate']}（{t['switch']['segments']} 段）")
    print(f"  合计 ROLLBACK: 接纳 {t['rollback']['accepted']}，"
          f"判重 {t['rollback']['duplicate']}（{t['rollback']['segments']} 段）")


def _print_entry_ledger(entry_id: str, rows: list[dict]) -> None:
    print(f"入口 {entry_id} 的全量阶段段（共 {len(rows)} 段）")
    print(f"  {'段ID':<8}{'归属计划':<16}{'阶段':<9}{'规则':<6}"
          f"{'接纳数':>8}{'判重数':>8}  状态")
    for r in rows:
        print(f"  {r['segment_id']:<8}{(r['plan_id'] or '-'):<16}"
              f"{r['phase_kind']:<9}{r['rule_version']:<6}"
              f"{r['accepted']:>8}{r['duplicate']:>8}  "
              f"{'已结清' if r['settled'] else '未结清'}")


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description="本地消息判重运维 CLI")
    parser.add_argument("--db", required=True, help="SQLite 数据库路径")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_init = sub.add_parser("init", help="初始化数据库")

    p_rule = sub.add_parser("add-rule", help="新增规则版本")
    p_rule.add_argument("--version", required=True)
    p_rule.add_argument("--attrs", required=True,
                        help="逗号分隔的属性名，共同组成去重键，如 source,id")

    sub.add_parser("list-rules", help="列出规则版本")
    sub.add_parser("list-entries", help="列出入口及实际生效版本")

    p_plan = sub.add_parser("create-plan", help="创建发布计划")
    p_plan.add_argument("--rule", required=True, help="目标规则版本")
    p_plan.add_argument("--batches", required=True,
                        help="批次 JSON 文件路径，如 [[\"e1\"],[\"e2\"]]")

    sub.add_parser("pause", help="暂停发布（已开始批次可收尾）")
    sub.add_parser("resume", help="恢复发布，按原顺序推进")
    sub.add_parser("rollback", help="回退：实际切换过的入口恢复发布前版本")
    sub.add_parser("status", help="查看各入口实际版本与发布进度")
    sub.add_parser("tick", help="手动推进一次状态机（调试用）")

    sub.add_parser("list-plans", help="列出全部计划编号（含已结束计划，可查旧账）")

    p_ledger = sub.add_parser(
        "ledger", help="按计划编号查各入口实际切换/回退段的接纳数与判重数")
    p_ledger.add_argument("--plan", required=True, help="计划编号")
    p_ledger.add_argument("--json", dest="as_json", action="store_true",
                          help="输出 JSON（默认人类可读表格）")

    p_eledger = sub.add_parser("entry-ledger",
                               help="查单个入口的全量阶段段（含基线段）")
    p_eledger.add_argument("--entry", required=True)
    p_eledger.add_argument("--json", dest="as_json", action="store_true")

    args = parser.parse_args(argv)
    conn = dbmod.connect(args.db)
    dbmod.init_db(conn)

    try:
        if args.cmd == "init":
            _print({"ok": True, "db": args.db})

        elif args.cmd == "add-rule":
            attrs = [a.strip() for a in args.attrs.split(",") if a.strip()]
            if not attrs:
                raise ValueError("--attrs 至少包含一个属性名")
            co.add_rule(conn, args.version, attrs)
            _print({"ok": True, "added_rule": args.version, "attrs": attrs})

        elif args.cmd == "list-rules":
            _print(co.list_rules(conn))

        elif args.cmd == "list-entries":
            _print(store.list_entries(conn))

        elif args.cmd == "create-plan":
            batches = _load_batches(args.batches)
            plan = co.create_plan(conn, args.rule, batches)
            co.tick(conn)
            _print({"ok": True, **plan})

        elif args.cmd == "pause":
            co.request_pause(conn)
            co.tick(conn)
            _print({"ok": True, "state": co.active_plan(conn)["state"]})

        elif args.cmd == "resume":
            co.request_resume(conn)
            co.tick(conn)
            _print({"ok": True, "state": co.active_plan(conn)["state"]})

        elif args.cmd == "rollback":
            state = co.request_rollback(conn)
            co.tick(conn)
            _print({"ok": True, "state": state})

        elif args.cmd == "tick":
            plan = co.tick(conn)
            _print({"ok": True, "active_plan": plan})

        elif args.cmd == "status":
            _print({
                "entries": store.list_entries(conn),
                "plan": co.plan_progress(conn),
            })

        elif args.cmd == "list-plans":
            _print(acct.list_plans(conn))

        elif args.cmd == "ledger":
            ledger = acct.plan_ledger(conn, args.plan)
            if args.as_json:
                _print(ledger)
            else:
                _print_ledger(ledger)

        elif args.cmd == "entry-ledger":
            rows = acct.entry_ledger(conn, args.entry)
            if args.as_json:
                _print(rows)
            else:
                _print_entry_ledger(args.entry, rows)
        else:  # pragma: no cover
            parser.error("unknown command")
    except (ValueError, RuntimeError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
