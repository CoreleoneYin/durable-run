"""业务组织架构配置（销售客户再分配场景）。

组织架构 = 团队 -> 销售列表。离职销售的「同组同事」从配置推导，不再写死。
默认内置配置（华东区 S1/S2/S3、华北区 S4/S5）；可用 BUSSINESS_ORG 环境变量
或 load_org(path) 指定 JSON 文件覆盖，例如：

```json
{"teams": {"华东区": ["S1", "S2", "S3", "S6"], "华北区": ["S4", "S5"]}}
```
"""
from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path


@dataclass(frozen=True)
class Org:
    """组织架构：teams = {团队名: [销售 id]}。"""
    teams: dict[str, list[str]] = field(default_factory=lambda: {
        "华东区": ["S1", "S2", "S3"],
        "华北区": ["S4", "S5"],
    })


DEFAULT_ORG = Org()


def load_org(path: str | Path | None = None) -> Org:
    """加载组织架构。优先级：显式 path > 环境变量 BUSSINESS_ORG > 内置默认。"""
    src = path or os.environ.get("BUSSINESS_ORG", "")
    if not src:
        return DEFAULT_ORG
    data = json.loads(Path(src).read_text(encoding="utf-8"))
    teams = data.get("teams")
    if not teams or not isinstance(teams, dict):
        raise ValueError(f"组织架构配置缺少 teams 字典: {src}")
    return Org(teams={str(k): [str(s) for s in v] for k, v in teams.items()})


def team_of(org: Org, salesperson: str) -> list[str]:
    """返回 salesperson 所在团队的成员列表；不在任何团队则返回全部销售（降级）。"""
    for members in org.teams.values():
        if salesperson in members:
            return list(members)
    return [s for members in org.teams.values() for s in members]


def colleagues_of(org: Org, salesperson: str) -> list[str]:
    """同组同事 = 所在团队中除本人外的销售。"""
    return [s for s in team_of(org, salesperson) if s != salesperson]
