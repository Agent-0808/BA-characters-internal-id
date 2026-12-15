"""
学生姓名人工修正表模块

修正表为手动维护文件（随 main 分支代码走，勿写入爬虫产物），
用于手动修正上游数据源中的命名问题。

应用时机为角色聚合完成之后、写入中间 JSON 之前，逐条做三态判定：
    - 源值等于 from：替换为 to
    - 源值已等于 to：不改，提示该条可删除（源站可能已自行修正）
    - 其它情况（含 id 不存在）：不改并告警，需人工复查
"""

import json
import logging
import os
from functools import cache
from pathlib import Path
from typing import Any

from .config import NAME_OVERRIDES_FILENAME
from .models import Student


@cache
def get_overrides() -> list[dict[str, Any]]:
    """加载姓名修正表（带缓存），缺失时返回空列表并告警"""
    filepath = Path(__file__).parent / NAME_OVERRIDES_FILENAME
    if not filepath.exists():
        logging.warning(f"姓名修正表不存在: {filepath}，将不做任何名称修正")
        return []
    with open(filepath, 'r', encoding='utf-8') as f:
        return json.load(f)


def _warn(message: str) -> None:
    """记录告警；在 GitHub Actions 中额外输出 annotation，便于在运行摘要中查看"""
    logging.warning(message)
    if os.environ.get("GITHUB_ACTIONS") == "true":
        print(f"::warning::{message}", flush=True)


def apply_overrides(students: list[Student]) -> int:
    """应用姓名修正表，返回实际替换的条目数"""
    overrides = get_overrides()
    if not overrides:
        return 0

    index = {s.id: s for s in students}
    applied = 0

    for entry in overrides:
        student_id = entry.get("id")
        field = entry.get("field", "")
        source = entry.get("from", "")
        target = entry.get("to", "")

        if not isinstance(student_id, int) or not field:
            _warn(f"姓名修正表条目格式无效，已跳过: {entry}")
            continue

        student = index.get(student_id)
        if student is None:
            _warn(f"姓名修正表指向的学生不存在（id={student_id}，field={field}）")
            continue

        current = getattr(student, field)
        if current == target:
            _warn(f"学生 id={student_id} 的 {field} 已是修正值，建议删除该条修正")
        elif current == source:
            setattr(student, field, target)
            applied += 1
        else:
            _warn(
                f"学生 id={student_id} 的 {field} 与预期原值不符，未修正"
                f"（预期 {source!r}，实得 {current!r}）"
            )

    if applied:
        logging.info(f"姓名修正表已应用 {applied} 条替换")
    return applied
