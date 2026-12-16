"""A filename registers one instance of a named template."""

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from ..util import canonical_json, sha256_bytes
from .templates.evocalrank import Evocalrank
from .templates.recent_keyword import RecentKeyword
from .templates.recent_uploader import RecentUploader

TEMPLATES = {"recent-keyword": RecentKeyword, "recent-uploader": RecentUploader, "evocalrank": Evocalrank}


@dataclass(frozen=True)
class Instance:
    name: str
    template: str
    enabled: bool
    schedule: str
    params: dict
    digest: str
    timeout_seconds: Optional[int] = None

    def __post_init__(self):
        if self.timeout_seconds is None:
            object.__setattr__(self, "timeout_seconds", TEMPLATES[self.template].default_timeout_seconds)
        elif type(self.timeout_seconds) is not int or self.timeout_seconds <= 0:
            raise ValueError(f"{self.name}: timeout_seconds must be a positive integer")

    @property
    def schedule_digest(self) -> str:
        settings = dict(template=self.template, enabled=self.enabled, schedule=self.schedule,
                        timeout_seconds=self.timeout_seconds)
        return sha256_bytes(canonical_json(settings).encode("utf-8"))

    def build(self):
        return TEMPLATES[self.template](self.params)


def read_instance(path: Path) -> Instance:
    import yaml
    from croniter import croniter

    if path.is_symlink() or not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,63}", path.stem):
        raise ValueError(f"{path.name}: expected a regular config with a lowercase instance ID "
                         "of 1-64 characters")
    data = path.read_bytes()
    try:
        config = yaml.safe_load(data)
    except yaml.YAMLError as exc:
        raise ValueError(f"invalid YAML in {path.name}") from exc
    allowed = {"template", "enabled", "schedule", "params", "timeout_seconds"}
    if not isinstance(config, dict) or config.keys() - allowed:
        raise ValueError(f"invalid config fields in {path.name}")
    template = config.get("template")
    if not isinstance(template, str) or template not in TEMPLATES:
        raise ValueError(f"unknown template in {path.name}")
    # Keep existing IDs without an underscore bound to their original state.
    prefix, separator, description = path.stem.partition("_")
    if separator and (prefix != template or not re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*", description)):
        raise ValueError(f"{path.name}: expected instance ID {template}_<kebab-case-description>")
    enabled = config.get("enabled", True)
    if type(enabled) is not bool:
        raise ValueError(f"invalid enabled flag in {path.name}")
    schedule = config.get("schedule")
    if not isinstance(schedule, str) or len(schedule.split()) != 5 or not croniter.is_valid(schedule):
        raise ValueError(f"expected a five-field cron schedule in {path.name}")
    if "timeout_seconds" in config and config["timeout_seconds"] is None:
        raise ValueError(f"{path.name}: timeout_seconds must be a positive integer")
    instance = Instance(path.stem, template, enabled, schedule, config.get("params"), sha256_bytes(data),
                        config.get("timeout_seconds"))
    instance.build()
    return instance


def instances(root: Path, name=None) -> dict:
    folder = root / "fetchers"
    # An explicit directory replaces the bundled registry, even when empty.
    try:
        folder.lstat()
    except FileNotFoundError:
        folder = Path(__file__).with_name("instances")
    result = {}
    for path in sorted(folder.iterdir()):
        if path.suffix not in (".yaml", ".yml") or (name is not None and path.stem != name):
            continue
        if path.stem in result:
            raise ValueError(f"duplicate fetcher ID: {path.stem}")
        result[path.stem] = read_instance(path)
    if not result:
        raise ValueError(f"no matching fetcher config in {folder}")
    return result
