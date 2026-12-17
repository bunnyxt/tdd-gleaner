"""One YAML file registers a scheduled runner and its logical fetchers."""

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from ..util import canonical_json, sha256_bytes
from .templates.evocalrank import Evocalrank
from .templates.recent_keyword import RecentKeyword
from .templates.recent_uploader import RecentUploader

TEMPLATES = {"recent-keyword": RecentKeyword, "recent-uploader": RecentUploader, "evocalrank": Evocalrank}
RUNNER_ID = re.compile(r"[a-z0-9][a-z0-9_-]{0,63}")
SUFFIXES = (".yaml", ".yml")
BUNDLED = Path(__file__).with_name("instances")


@dataclass(frozen=True)
class Fetcher:
    fetcher_id: str
    template: str
    params: dict

    def build(self):
        return TEMPLATES[self.template](self.params)


@dataclass(frozen=True)
class Runner:
    name: str
    template: str
    enabled: bool
    schedule: str
    params: dict
    digest: str
    timeout_seconds: Optional[int] = None

    def __post_init__(self):
        if re.fullmatch(r"recent-uploader_[0-9]+", self.name):
            raise ValueError(f"{self.name}: numeric uploader IDs are reserved for logical fetchers")
        if self.timeout_seconds is None:
            object.__setattr__(self, "timeout_seconds", TEMPLATES[self.template].default_timeout_seconds)
        elif type(self.timeout_seconds) is not int or self.timeout_seconds <= 0:
            raise ValueError(f"{self.name}: timeout_seconds must be a positive integer")

    @property
    def runner_id(self) -> str:
        return self.name

    @property
    def fetchers(self) -> tuple[Fetcher, ...]:
        if self.template != "recent-uploader":
            return (Fetcher(self.name, self.template, self.params),)
        # Use the template's canonical decimal IDs so changing the group keeps state.
        return tuple(Fetcher(f"recent-uploader_{mid}", self.template, dict(self.params, mids=[mid]))
                     for mid in self.build().mids)

    @property
    def schedule_digest(self) -> str:
        settings = dict(template=self.template, enabled=self.enabled, schedule=self.schedule,
                        timeout_seconds=self.timeout_seconds)
        return sha256_bytes(canonical_json(settings).encode("utf-8"))

    def build(self):
        return TEMPLATES[self.template](self.params)


Instance = Runner  # Existing callers construct runners with the original positional arguments.


def read_instance(path: Path) -> Runner:
    import yaml
    from croniter import croniter

    class ConfigLoader(yaml.SafeLoader):
        def construct_mapping(self, node, deep=False):
            mapping = super().construct_mapping(node, deep=deep)
            # A repeated key would silently replace an earlier declaration.
            if len(mapping) != len(node.value):
                raise ValueError(f"duplicate YAML key in {path.name} "
                                 f"(mapping at line {node.start_mark.line + 1})")
            return mapping

    if path.is_symlink() or not RUNNER_ID.fullmatch(path.stem):
        raise ValueError(f"{path.name}: expected a regular config with a lowercase instance ID "
                         "of 1-64 characters")
    data = path.read_bytes()
    try:
        config = yaml.load(data, Loader=ConfigLoader)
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
    runner = Runner(path.stem, template, enabled, schedule, config.get("params"), sha256_bytes(data),
                    config.get("timeout_seconds"))
    try:
        runner.build()
    except ValueError as exc:
        raise ValueError(f"{path.name}: {exc}") from exc
    return runner


def _claim(owners, kind, value, path):
    key = kind, value
    if key in owners:
        label = f"{kind} {value}" if kind.endswith(" ID") else kind
        raise ValueError(f"duplicate {label} in {owners[key]} and {path.name}")
    owners[key] = path.name


def instances(root: Path, name=None) -> dict:
    folder = root / "fetchers"
    # An explicit directory replaces the bundled registry, even when empty.
    try:
        folder.lstat()
    except FileNotFoundError:
        folder = BUNDLED
    if name is None:
        paths = sorted(folder.iterdir())
    else:
        # A scheduled child only needs its own file. Never treat an ID as a path.
        if not RUNNER_ID.fullmatch(name):
            raise ValueError("invalid runner instance ID")
        paths = [folder / (name + suffix) for suffix in SUFFIXES]
        paths = [p for p in paths if p.is_symlink() or p.exists()]
    result, owners = {}, {}
    for path in paths:
        if path.suffix not in SUFFIXES:
            continue
        _claim(owners, "runner ID", path.stem, path)
        runner = read_instance(path)
        result[runner.name] = runner
        # The shared registry reserves every source, including disabled entries.
        # Private experiments can still compare multiple schedules for a query.
        if name is None and (folder == BUNDLED or (runner.enabled and runner.template == "recent-uploader")):
            for fetcher in runner.fetchers:
                _claim(owners, "fetcher ID", fetcher.fetcher_id, path)
                if fetcher.template == "recent-keyword":
                    _claim(owners, "keyword", fetcher.params["keyword"], path)
                elif fetcher.template == "evocalrank":
                    _claim(owners, "evocalrank", None, path)
    if not result:
        raise ValueError(f"no matching fetcher config in {folder}")
    return result
