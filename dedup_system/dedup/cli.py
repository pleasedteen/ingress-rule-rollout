"""运维 CLI：规则、发布计划、暂停/恢复/回退、进度查询。

短命命令，直接操作共享 SQLite；推进动作同时触发一次 tick，
因此即使发布器暂时不在运行，命令本身也能推进可推进的状态
（需要入口回填的切换仍会等待入口进程）。
"""
from __future__ import annotations

import json
import sys
from typing import Any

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

    p_pause = sub.add_parser("pause", help="暂停发布（已开始批次可收尾）")
    p_pause.add_argument("--plan", default=None,
                         help="计划 ID；省略时取最近的在途计划")
    p_resume = sub.add_parser("resume", help="恢复发布，按原顺序推进")
    p_resume.add_argument("--plan", default=None,
                          help="计划 ID；省略时取最近的在途计划")
    p_rb = sub.add_parser(
        "rollback",
        help="回退：实际切换过的入口恢复发布前版本；入口冲突整单拒绝")
    p_rb.add_argument("--plan", default=None,
                      help="计划 ID；省略时取最近创建的计划")
    sub.add_parser("status", help="查看各入口实际版本与全部计划进度")
    sub.add_parser("list-plans", help="列出全部计划（含并行在途计划）")
    sub.add_parser("tick", help="手动推进一次状态机（调试用）")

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
            plan = co.request_pause(conn, args.plan)
            co.tick(conn)
            _print({"ok": True, "plan_id": plan["plan_id"],
                    "state": plan["state"]})

        elif args.cmd == "resume":
            plan = co.request_resume(conn, args.plan)
            co.tick(conn)
            _print({"ok": True, "plan_id": plan["plan_id"],
                    "state": plan["state"]})

        elif args.cmd == "rollback":
            state = co.request_rollback(conn, args.plan)
            co.tick(conn)
            _print({"ok": True, "state": state})

        elif args.cmd == "tick":
            plan = co.tick(conn)
            _print({"ok": True, "active_plan": plan})

        elif args.cmd == "list-plans":
            _print(co.list_plans(conn))

        elif args.cmd == "status":
            _print({
                "entries": store.list_entries(conn),
                "plan": co.plan_progress(conn),
                "plans": co.plan_progress_all(conn),
            })
        else:  # pragma: no cover
            parser.error("unknown command")
    except (ValueError, RuntimeError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
