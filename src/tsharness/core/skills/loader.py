"""Skills: markdown playbooks with YAML frontmatter, loaded on demand by agents (``load_skill`` tool).

    ---
    name: weekly-demand-review
    description: Standard weekly re-forecast and exception review
    ---
    1. ...
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

from tsharness.kernel.effects import Disposer


def parse_frontmatter(text: str) -> tuple[dict[str, Any], str]:
    if text.startswith("---"):
        parts = text.split("---", 2)
        if len(parts) >= 3:
            meta = yaml.safe_load(parts[1]) or {}
            return meta, parts[2].lstrip("\n")
    return {}, text


@dataclass
class Skill:
    name: str
    description: str
    body: str
    path: str = ""
    agents: list[str] | None = None


class SkillService:
    def __init__(self) -> None:
        self._skills: dict[str, Skill] = {}

    def add(self, skill: Skill) -> Disposer:
        self._skills[skill.name] = skill

        def _off() -> None:
            if self._skills.get(skill.name) is skill:
                del self._skills[skill.name]

        return Disposer(_off, label=f"skill:{skill.name}")

    def load_dir(self, d: Path) -> list[Disposer]:
        out = []
        if d.exists():
            for p in sorted(d.glob("*.md")):
                meta, body = parse_frontmatter(p.read_text())
                name = meta.get("name") or p.stem
                out.append(
                    self.add(Skill(name=name, description=meta.get("description", ""), body=body, path=str(p), agents=meta.get("agents")))
                )
        return out

    def get(self, name: str) -> Skill | None:
        return self._skills.get(name)

    def list(self, agent: str | None = None) -> list[Skill]:
        return [s for s in self._skills.values() if agent is None or not s.agents or agent in s.agents]

    def catalog(self, agent: str | None = None) -> str:
        items = self.list(agent)
        if not items:
            return ""
        lines = [f"- {s.name}: {s.description}" for s in sorted(items, key=lambda s: s.name)]
        return "## Skills (load with the load_skill tool when relevant)\n" + "\n".join(lines)
