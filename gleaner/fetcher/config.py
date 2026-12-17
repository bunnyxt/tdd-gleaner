"""Expand YAML declarations into independently addressable instances."""

import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from ..util import canonical_json, sha256_bytes
from .scheduling.schedule import parse_schedule
from .templates.evocalrank import Evocalrank
from .templates.listings import parse_mid
from .templates.recent_keyword import RecentKeyword
from .templates.recent_uploader import RecentUploader

TEMPLATES = {"recent-keyword": RecentKeyword, "recent-uploader": RecentUploader, "evocalrank": Evocalrank}
IDENTIFIER = re.compile(r"[a-z0-9][a-z0-9_-]{0,63}")
SUFFIX = re.compile(r"[a-z0-9]+(?:-[a-z0-9]+)*")
SUFFIXES = (".yaml", ".yml")
BUNDLED = Path(__file__).with_name("instances")


@dataclass(frozen=True)
class Instance:
    """One registered keyword, uploader or ranking feed with its own schedule."""

    instance_id: str
    template: str
    enabled: bool
    schedule: str
    params: dict
    digest: str
    timeout_seconds: Optional[int] = None
    config_file: Optional[str] = None

    def __post_init__(self):
        if not IDENTIFIER.fullmatch(self.instance_id):
            raise ValueError("expected a lowercase instance ID of 1-64 characters")
        prefix, separator, suffix = self.instance_id.partition("_")
        if separator and (prefix != self.template or not SUFFIX.fullmatch(suffix)):
            raise ValueError("expected instance ID <template>_<kebab-case-description>")
        if self.template == "recent-uploader":
            if self.instance_id != f"recent-uploader_{parse_mid(self.params.get('mid'))}":
                raise ValueError("uploader ID must match its canonical MID")
        if self.timeout_seconds is None:
            object.__setattr__(self, "timeout_seconds", TEMPLATES[self.template].default_timeout_seconds)
        elif type(self.timeout_seconds) is not int or self.timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be a positive integer")

    @property
    def schedule_digest(self) -> str:
        settings = dict(template=self.template, enabled=self.enabled, schedule=self.schedule,
                        timeout_seconds=self.timeout_seconds)
        return sha256_bytes(canonical_json(settings).encode("utf-8"))

    def build(self):
        return TEMPLATES[self.template](self.params)


def _entries(template, params, stem):
    if not isinstance(params, dict):
        raise ValueError("expected a parameter mapping")
    if template == "recent-uploader":
        if "mid" in params and "mids" in params:
            raise ValueError("specify mid or mids, not both")
        options = dict(params)
        mids = options.pop("mids") if "mids" in options else [options.pop("mid", None)]
        if not isinstance(mids, list) or not mids:
            raise ValueError("expected a nonempty list of MIDs")
        for value in mids:
            mid = parse_mid(value)
            yield f"recent-uploader_{mid}", dict(options, mid=mid)
    elif template == "recent-keyword" and "keywords" in params:
        options = dict(params)
        keywords = options.pop("keywords")
        if not isinstance(keywords, dict) or not keywords or "keyword" in params:
            raise ValueError("expected a nonempty keywords mapping without keyword")
        for slug, keyword in keywords.items():
            if not isinstance(slug, str) or not SUFFIX.fullmatch(slug):
                raise ValueError("expected a kebab-case keyword ID suffix")
            yield f"recent-keyword_{slug}", dict(options, keyword=keyword)
    else:
        # Single keywords and rankings retain existing file-based identities.
        yield stem, params


def _definition(path, data):
    import yaml

    class ConfigLoader(yaml.SafeLoader):
        def construct_mapping(self, node, deep=False):
            mapping = super().construct_mapping(node, deep=deep)
            if len(mapping) != len(node.value):
                raise ValueError(f"duplicate YAML key at line {node.start_mark.line + 1}")
            return mapping

    def decimal(loader, node):
        # YAML 1.1 would read a zero-padded uploader ID such as 012 as octal.
        value = loader.construct_scalar(node)
        if not re.fullmatch(r"[+-]?[0-9]+", value):
            raise ValueError(f"expected a decimal integer at line {node.start_mark.line + 1}")
        return int(value, 10)

    ConfigLoader.add_constructor("tag:yaml.org,2002:int", decimal)

    try:
        config = yaml.load(data, Loader=ConfigLoader)
    except yaml.YAMLError as exc:
        raise ValueError("invalid YAML") from exc
    allowed = {"template", "enabled", "schedule", "params", "timeout_seconds"}
    if not isinstance(config, dict) or config.keys() - allowed:
        raise ValueError("invalid config fields")
    template = config.get("template")
    if not isinstance(template, str) or template not in TEMPLATES:
        raise ValueError("unknown template")
    enabled = config.get("enabled", True)
    if type(enabled) is not bool:
        raise ValueError("invalid enabled flag")
    schedule = parse_schedule(config.get("schedule"))
    if "timeout_seconds" in config and config["timeout_seconds"] is None:
        raise ValueError("timeout_seconds must be a positive integer")
    digest = sha256_bytes(data)
    for name, params in _entries(template, config.get("params"), path.stem):
        instance = Instance(name, template, enabled, schedule, params, digest,
                            config.get("timeout_seconds"), path.name)
        instance.build()
        yield instance


def _read(path):
    if path.is_symlink() or not IDENTIFIER.fullmatch(path.stem) or path.suffix not in SUFFIXES:
        raise ValueError(f"{path.name}: expected a regular YAML file with a lowercase name")
    return path.read_bytes()


def load_registry(folder: Path, *, allow_empty=False, private=False) -> dict:
    result, keywords = {}, {}
    ranking = None
    for path in sorted(folder.iterdir()):
        if path.suffix not in SUFFIXES:
            continue
        try:
            for instance in _definition(path, _read(path)):
                key = instance.instance_id
                if key in result:
                    raise ValueError(f"duplicate instance ID {key} in {result[key].config_file} and {path.name}")
                result[key] = instance
                # Private registries can run side-by-side keyword experiments.
                if instance.template == "recent-keyword" and not private:
                    word = instance.params["keyword"]
                    if word in keywords:
                        raise ValueError(f"duplicate keyword in {keywords[word]} and {path.name}")
                    keywords[word] = path.name
                if instance.template == "evocalrank":
                    if ranking:
                        raise ValueError(f"duplicate evocalrank in {ranking} and {path.name}")
                    ranking = path.name
        except ValueError as exc:
            raise ValueError(f"{path.name}: {exc}") from exc
    if not result and not allow_empty:
        raise ValueError("no matching instance config")
    return result


def registry_folder(root):
    folder = root / "instances"
    try:
        folder.lstat()
    except FileNotFoundError:
        # Never silently switch an existing private runtime to the bundled registry.
        legacy = root / "fetchers"
        if legacy.exists() or legacy.is_symlink():
            raise ValueError("rename the runtime directory fetchers/ to instances/") from None
        return BUNDLED
    if folder.is_symlink() or not folder.is_dir():
        raise ValueError("expected a regular instances directory")
    return folder


def instances(root: Path, name=None) -> dict:
    if name is not None and not IDENTIFIER.fullmatch(name):
        raise ValueError("invalid instance ID")
    folder = registry_folder(root)
    registered = load_registry(folder, private=folder != BUNDLED)
    if name is None:
        return registered
    if name not in registered:
        raise ValueError(f"no matching instance: {name}")
    return {name: registered[name]}


def scheduled_instance(root, name, config_file, snapshot):
    """Use one validated expansion when the file is unchanged, reloading edits."""
    if Path(config_file).name != config_file:
        raise ValueError("invalid definition file")
    path = registry_folder(root) / config_file
    data = _read(path)
    if snapshot:
        cached = Instance(**json.loads(snapshot))
        if cached.instance_id == name and cached.config_file == config_file and cached.digest == sha256_bytes(data):
            return cached
    matches = [item for item in _definition(path, data) if item.instance_id == name]
    if len(matches) != 1:
        raise ValueError(f"restart the scheduler to apply registration changes for {name}")
    return matches[0]
