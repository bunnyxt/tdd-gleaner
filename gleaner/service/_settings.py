"""Validate private configuration once per client, before any requests."""

import math
import random
import re
from itertools import cycle


def workers(entries):
    if not isinstance(entries, list):
        raise ValueError("expected a worker list")
    pool = []
    ids = set()
    for entry in entries:
        if not isinstance(entry, dict) or entry.keys() - {"id", "url", "weight", "enabled"}:
            raise ValueError("expected worker id, url, weight and enabled")
        name, url = entry.get("id"), entry.get("url")
        weight, enabled = entry.get("weight", 1), entry.get("enabled", True)
        if not isinstance(name, str) or not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", name) or name in ids:
            raise ValueError("expected a unique worker id")
        ids.add(name)
        if not isinstance(url, str) or not re.fullmatch(r"https://[a-zA-Z0-9.-]+/?", url):
            raise ValueError("expected an HTTPS worker root")
        host = url.removeprefix("https://").rstrip("/")
        if len(host) > 253 or any(not 1 <= len(label) <= 63 or label.startswith("-") or label.endswith("-")
                                  for label in host.split(".")):
            raise ValueError("invalid worker hostname")
        if type(enabled) is not bool or type(weight) is not int or not 1 <= weight <= 2**31 - 1:
            raise ValueError("expected a boolean enabled flag and a positive integer weight")
        if enabled:
            pool.append((name, url.rstrip("/"), weight))
    if not pool:
        raise ValueError("expected at least one enabled worker")
    return pool


class Policy:
    def __init__(self, user_agents, timeout_seconds=20, delay_seconds=3, max_attempts=4, pace_seconds=None):
        if type(max_attempts) is not int or max_attempts < 1:
            raise ValueError("max_attempts must be a positive integer")
        if pace_seconds is None:
            pace_seconds = delay_seconds  # by default one delay paces calls and retries alike
        if (any(type(n) not in (int, float) or not math.isfinite(n)
                for n in (timeout_seconds, delay_seconds, pace_seconds))
                or timeout_seconds <= 0 or delay_seconds < 0 or pace_seconds < 0):
            raise ValueError("expected a positive timeout and nonnegative delays in seconds")
        if not isinstance(user_agents, list) or not user_agents or not all(
            isinstance(ua, str) and ua == ua.strip() and re.fullmatch(r"[ -~]{1,512}", ua)
            for ua in user_agents
        ):
            raise ValueError("expected a nonempty list of printable ASCII user agents")
        agents = list(dict.fromkeys(user_agents))
        # Short-lived clients should not all begin with the first configured agent.
        random.shuffle(agents)
        self.agents = cycle(agents)
        self.agent_count = len(agents)
        self.timeout = timeout_seconds
        self.delay = delay_seconds  # before retry n: delay * (n - 1)
        self.pace = pace_seconds  # before a call's first send, after this client's previous send
        self.max_attempts = max_attempts


def policies(config, paths):
    keys = {"user_agents", "timeout_seconds", "delay_seconds", "max_attempts", "pace_seconds"}
    overrides = config.get("endpoints", {})
    if (config.keys() - keys - {"endpoints", "workers"} or not isinstance(overrides, dict)
            or overrides.keys() - paths.keys()):
        raise ValueError("unknown service option or endpoint")
    defaults = {key: config[key] for key in keys & config.keys()}
    defaults.setdefault("user_agents", ["tdd-gleaner/0.1"])
    result = {}
    for endpoint in paths:
        settings = overrides.get(endpoint, {})
        if not isinstance(settings, dict) or settings.keys() - keys:
            raise ValueError(f"invalid settings for {endpoint}")
        result[endpoint] = Policy(**{**defaults, **settings})
    return result
