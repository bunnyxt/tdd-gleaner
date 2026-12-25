"""Private checker configuration: one JSON file outside version control.

Relative paths are resolved against the configuration file's directory.
Secrets never live in this file: the database password comes from libpq
(for example a password file) and the model key from the environment or a
separate credentials file.
"""

import json
import math
import os
import re
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

from ..util import canonical_json, sha256_bytes

CONFIG_ENV = "GLEANER_CHECKER_CONFIG"
DSN_ENV = "GLEANER_CHECKER_DSN"
FLAGS = ("uses_voicebank", "is_vocal_work")
FETCH_RETRY_DELAYS = (60, 120, 300, 1800, 2 * 3600, 12 * 3600, 24 * 3600)
_QUALIFIED = re.compile(r"[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*")


class ConfigError(ValueError):
    pass


@dataclass(frozen=True)
class Policy:
    """Turns the two probabilities into a verdict.

    ``include`` rules pass when both probabilities reach their floors.
    ``stop`` rules fire when either probability is below its ceiling.
    """

    name: str
    type: str
    thresholds: Dict[str, float]

    @property
    def rule(self) -> Dict[str, Any]:
        return {"type": self.type, **self.thresholds}

    @property
    def rule_sha256(self) -> str:
        return sha256_bytes(canonical_json(self.rule).encode("utf-8"))

    def verdict(self, probabilities: Dict[str, float]) -> bool:
        if self.type == "include":
            return all(probabilities[f] >= self.thresholds[f] for f in FLAGS)
        return any(probabilities[f] < self.thresholds[f] for f in FLAGS)


@dataclass(frozen=True)
class CheckerSpec:
    name: str
    provider: str
    model: str
    questions: Dict[str, str]
    questions_sha256: str
    timeout: float
    max_attempts: int
    input_schema: str = "v1"
    model_proxy: Tuple[str, ...] = ()  # socks5h://host:port addresses, model requests only


@dataclass
class Config:
    path: Path
    dsn: Optional[str]
    schema: str
    message_table: str
    listen_host: str
    listen_port: int
    bilibili: Path
    credentials: Optional[Path]
    checker: CheckerSpec
    policies: Dict[str, Policy]
    threads: int = 16
    lease_seconds: int = 300
    max_tries: int = 5
    retry_delay_seconds: float = 60.0
    linear_fetch_retries: bool = False
    failure_window: int = 500
    max_failure_rate: float = 0.02
    extra: Dict[str, Any] = field(default_factory=dict)
    new_checker: Optional[CheckerSpec] = None
    pool_max_size: int = 12
    pool_max_idle_seconds: float = 10.0

    def retry_delay(self, tries: int, *, fetch: bool) -> Optional[float]:
        """Seconds after a failed job attempt, or None when it was the last try."""
        if fetch and not self.linear_fetch_retries:
            return FETCH_RETRY_DELAYS[tries - 1] if 1 <= tries <= len(FETCH_RETRY_DELAYS) else None
        return self.retry_delay_seconds * tries if tries < self.max_tries else None


def _require(data, key, kind, where):
    value = data.get(key)
    if not isinstance(value, kind) or isinstance(value, bool) and kind is not bool:
        raise ConfigError(f"{where}{key}: expected {getattr(kind, '__name__', kind)}")
    return value


def _table(value, where) -> Optional[str]:
    if value is None:
        return None
    if not isinstance(value, str) or not _QUALIFIED.fullmatch(value):
        raise ConfigError(f"{where}: expected a schema-qualified lowercase table name")
    return value


def _model_proxy(value) -> Tuple[str, ...]:
    """One proxy address or a list of up to 64; threads are spread across them."""
    if value is None:
        return ()
    values = [value] if isinstance(value, str) else value
    from .proxy import parse_proxy
    if not isinstance(values, list) or not 1 <= len(values) <= 64 or len(set(map(str, values))) != len(values):
        raise ConfigError("checker.model_proxy: expected an address or a list of 1 to 64 distinct addresses")
    for item in values:
        try:
            parse_proxy(item if isinstance(item, str) else "")
        except ValueError:
            raise ConfigError("checker.model_proxy: expected socks5h://host:port") from None
    return tuple(values)


def _policy(name_hint, raw) -> Policy:
    where = f"policies.{name_hint}."
    if not isinstance(raw, dict):
        raise ConfigError(f"{where}: expected an object")
    name = _require(raw, "name", str, where)
    kind = raw.get("type")
    if kind not in ("include", "stop"):
        raise ConfigError(f"{where}type: expected 'include' or 'stop'")
    thresholds = {}
    for flag in FLAGS:
        value = raw.get(flag)
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 <= value <= 1:
            raise ConfigError(f"{where}{flag}: expected a threshold in [0, 1]")
        thresholds[flag] = float(value)
    if set(raw) - {"name", "type", *FLAGS}:
        raise ConfigError(f"{where}: unknown keys")
    return Policy(name, kind, thresholds)


def load_questions(path: Path) -> Dict[str, str]:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        raise ConfigError("cannot read the questions file") from None
    questions = data.get("questions") if isinstance(data, dict) else None
    if not isinstance(questions, dict) or set(questions) != set(FLAGS) or not all(
            isinstance(v, str) and v for v in questions.values()):
        raise ConfigError(f"questions file must define exactly {', '.join(FLAGS)}")
    return {flag: questions[flag] for flag in FLAGS}


def load(path=None) -> Config:
    raw_path = path or os.environ.get(CONFIG_ENV)
    if not raw_path:
        raise ConfigError(f"pass --config or set {CONFIG_ENV}")
    path = Path(raw_path).expanduser().resolve()
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        raise ConfigError("cannot read the checker configuration") from None
    if not isinstance(data, dict):
        raise ConfigError("checker configuration must be a JSON object")
    base = path.parent

    def resolve(value):
        return (base / Path(value).expanduser()).resolve()

    schema = data.get("schema", "tdd_gleaner")
    if not isinstance(schema, str) or not schema or len(schema) > 63 or '"' in schema:
        raise ConfigError("schema: expected a non-empty name without double quotes")

    db = data.get("database", {})
    if not isinstance(db, dict) or set(db) - {"dsn", "pool_max_size", "pool_max_idle_seconds"}:
        raise ConfigError("database: expected an object with optional dsn, pool_max_size and pool_max_idle_seconds")
    pool_max_size = _positive_int(db.get("pool_max_size", 12), "database.pool_max_size")
    if pool_max_size < 4:
        raise ConfigError("database.pool_max_size: expected at least 4 connections")
    dsn = os.environ.get(DSN_ENV) or db.get("dsn")

    listen = data.get("listen", {})
    host = listen.get("host", "127.0.0.1")
    port = listen.get("port", 8710)
    if not isinstance(host, str) or isinstance(port, bool) or not isinstance(port, int) or not 0 <= port < 65536:
        raise ConfigError("listen: expected host and port")

    c = data.get("checker")
    if not isinstance(c, dict):
        raise ConfigError("checker: expected an object")
    provider = c.get("provider", "jev")
    if provider != "jev":
        raise ConfigError("checker.provider: only 'jev' is supported")
    questions_path = resolve(_require(c, "questions", str, "checker."))
    questions = load_questions(questions_path)
    spec = CheckerSpec(
        name=_require(c, "name", str, "checker."),
        provider=provider,
        model=_require(c, "model", str, "checker."),
        questions=questions,
        questions_sha256=sha256_bytes(canonical_json(questions).encode("utf-8")),
        timeout=_positive_number(c.get("timeout_seconds", 30), "checker.timeout_seconds"),
        max_attempts=_positive_int(c.get("max_attempts", 4), "checker.max_attempts"),
        model_proxy=_model_proxy(c.get("model_proxy")),
    )

    policies_raw = data.get("policies")
    if not isinstance(policies_raw, dict) or set(policies_raw) != {"new", "stock"}:
        raise ConfigError("policies: expected exactly 'new' and 'stock'")
    # Keep the checker identity separate from the archived threshold rule.
    # Shared transport settings and credentials stay on the service checker.
    new_checker = None
    new = policies_raw["new"]
    if isinstance(new, dict) and "checker" in new:
        override = new.pop("checker")
        if not isinstance(override, dict) or set(override) != {"name", "model", "questions"}:
            raise ConfigError("policies.new.checker: expected name, model and questions")
        if not all(isinstance(v, str) and v.strip() for v in override.values()):
            raise ConfigError("policies.new.checker: expected non-empty strings")
        questions = load_questions(resolve(override["questions"]))
        new_checker = replace(spec, name=override["name"], model=override["model"], questions=questions,
                              questions_sha256=sha256_bytes(canonical_json(questions).encode("utf-8")))
    policies = {key: _policy(key, value) for key, value in policies_raw.items()}
    if policies["new"].type != "include" or policies["stock"].type != "stop":
        raise ConfigError("policies: 'new' must be an include rule and 'stock' a stop rule")
    names = [p.name for p in policies.values()]
    if len(names) != len(set(names)):
        raise ConfigError("policies: names must be unique")

    workers = data.get("workers", {})
    guards = data.get("guards", {})
    removed = [k for k in ("max_model_calls", "max_cost_usd") if k in guards]
    if removed:
        raise ConfigError(f"guards: {', '.join(removed)} no longer exist; remove them")
    credentials = data.get("credentials")
    cfg = Config(
        path=path,
        dsn=dsn,
        pool_max_size=pool_max_size,
        pool_max_idle_seconds=_positive_number(db.get("pool_max_idle_seconds", 10), "database.pool_max_idle_seconds"),
        schema=schema,
        message_table=_table(data.get("message_table", "public.tdd_video_track_message"), "message_table"),
        listen_host=host,
        listen_port=port,
        bilibili=resolve(_require(data, "bilibili", str, "")),
        credentials=resolve(credentials) if credentials else None,
        checker=spec,
        new_checker=new_checker,
        policies=policies,
        threads=int(workers.get("threads", 16)),
        lease_seconds=int(workers.get("lease_seconds", 300)),
        max_tries=int(workers.get("max_tries", 5)),
        retry_delay_seconds=float(workers.get("retry_delay_seconds", 60)),
        # Preserve the linear schedule for deployments that set either option.
        linear_fetch_retries="max_tries" in workers or "retry_delay_seconds" in workers,
        failure_window=_positive_int(guards.get("failure_window", 500), "guards.failure_window"),
        max_failure_rate=_rate(guards.get("max_failure_rate", 0.02), "guards.max_failure_rate"),
    )
    if cfg.threads < 1 or cfg.max_tries < 1 or cfg.lease_seconds < 10:
        raise ConfigError("workers: threads and max_tries must be positive, lease_seconds at least 10")
    return cfg


def _positive_int(value, where) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ConfigError(f"{where}: expected a positive integer")
    return value


def _positive_number(value, where) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
        raise ConfigError(f"{where}: expected a positive number of seconds")
    return float(value)


def _rate(value, where) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or not 0 <= value <= 1:
        raise ConfigError(f"{where}: expected a rate in [0, 1]")
    return float(value)
