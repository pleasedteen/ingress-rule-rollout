"""判重键构造与规则版本工具。"""
from __future__ import annotations

import json
from typing import Iterable

# 缺属性统一哨兵，避免 "None" 与真实字符串碰撞
_MISSING = "\x00__MISSING__\x00"


def make_dedup_key(attrs: Iterable[str], message: dict) -> str:
    """按规则指定的属性名（有序）拼接判重键。

    消息形如 {"id": "x", "attrs": {"source": "a", ...}}，
    规则属性缺失时取哨兵值。
    """
    body = message.get("attrs", {}) or {}
    parts = [str(body.get(name, _MISSING)) for name in attrs]
    return json.dumps(parts, ensure_ascii=False, separators=(",", ":"))


def parse_attrs(attrs_json: str) -> list[str]:
    return json.loads(attrs_json)
