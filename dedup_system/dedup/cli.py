"""运维 CLI：规则、发布计划、暂停/恢复/回退、进度查询。

短命命令，直接操作共享 SQLite；推进动作同时触发一次 tick，
因此即使发布器暂时不在运行，命令本身也能推进可推进的状态
（需要入口回填的切换仍会等待入口进程）。
"""
from __future__ import annotations

import argparse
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


def _resolve_gray(args: argparse.Namespace) -> tuple[int | None, int | None]:
    """解析灰度门槛配置，返回 (样本数 N, 触线次数 K)；都未配置则 (None, None)。

    支持三种写法（可组合，命令行优先于配置文件）：
      --gray-samples N --gray-trip K
      --gray N:K                 （如 --gray 6:2）
      --gray-config file.json    （键 sample_n/trip_k，亦兼容 n/k 等别名）
    """
    n = getattr(args, "gray_samples", None)
    k = getattr(args, "gray_trip", None)

    shorthand = getattr(args, "gray", None)
    if shorthand:
        if ":" not in shorthand:
            raise ValueError("--gray 简写格式为 N:K，如 --gray 6:2")
        sn, sk = shorthand.split(":", 1)
        n = int(sn)
        k = int(sk)

    cfg_path = getattr(args, "gray_config", None)
    if cfg_path:
        with open(cfg_path, encoding="utf-8") as fh:
            cfg = json.load(fh)
        if not isinstance(cfg, dict):
            raise ValueError("--gray-config 文件必须是 JSON 对象")
        n_keys = ("gray_sample_n", "sample_n", "samples", "n", "N")
        k_keys = ("gray_trip_k", "trip_k", "trip_hits", "threshold", "k", "K")
        if n is None:
            n = next((cfg[key] for key in n_keys if key in cfg), None)
        if k is None:
            k = next((cfg[key] for key in k_keys if key in cfg), None)

    if n is None and k is None:
        return None, None
    if n is None or k is None:
        raise ValueError("灰度门槛需要同时配置样本数 N 与触线次数 K")
    n, k = int(n), int(k)
    if n < 1 or k < 1:
        raise ValueError("灰度样本数 N 与触线次数 K 都必须是正整数")
    return n, k


def main(argv: list[str] | None = None) -> int:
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
    p_plan.add_argument("--gray-samples", "--gray-sample-n", "--gray-sample",
                        dest="gray_samples", type=int, default=None,
                        help="可选灰度门槛：每个实际切换入口切换后采集的"
                             "有效判重样本数 N（接纳/拦截均计入）")
    p_plan.add_argument("--gray-trip", "--gray-trip-k", "--gray-trip-count",
                        dest="gray_trip", type=int, default=None,
                        help="可选灰度门槛：样本中“新版拦截而旧版接纳”累计"
                             "达到 K 次即触线熔断并回退本批已切换入口")
    p_plan.add_argument("--gray", default=None,
                        help="灰度配置简写 N:K，如 --gray 6:2（等价于上面两个参数）")
    p_plan.add_argument("--gray-config", default=None,
                        help="灰度配置 JSON 文件，如 "
                             "{\"sample_n\": 6, \"trip_k\": 2}")

    sub.add_parser("pause", help="暂停发布（已开始批次可收尾）")
    sub.add_parser("resume", help="恢复发布，按原顺序推进")
    sub.add_parser("rollback", help="回退：实际切换过的入口恢复发布前版本")
    sub.add_parser("status", help="查看各入口实际版本与发布进度")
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
            gray_n, gray_k = _resolve_gray(args)
            plan = co.create_plan(
                conn, args.rule, batches,
                gray_sample_n=gray_n, gray_trip_k=gray_k)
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
        else:  # pragma: no cover
            parser.error("unknown command")
    except (ValueError, RuntimeError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
