"""Reference rows and the context shared by all store operations."""

import re
from dataclasses import dataclass, field
from typing import Dict

from psycopg.types.json import Jsonb

from ..config import Config, Policy


MAX_ITEMS = 1000
MODES = ("new", "stock")
OVERRIDES = (None, "force_include", "force_exclude")
TAG_PATTERN = re.compile(r"[a-z0-9][a-z0-9._:-]{0,99}")  # same rule as the CHECK on request.tag


class RequestError(ValueError):
    """A client error: the HTTP layer answers 400."""


class Conflict(ValueError):
    """A request key was reused with different content: HTTP 409."""


@dataclass
class Context:
    """Reference rows created once at start-up."""

    config: Config
    checker_id: int
    policy_ids: Dict[str, int]  # policy name -> id
    _by_id: Dict[int, Policy] = field(default_factory=dict)

    def policy(self, key: str) -> Policy:
        return self.config.policies[key]

    def policy_by_id(self, conn, policy_id: int) -> Policy:
        """The policy a job was queued with, from the archive. A job queued before a
        threshold change keeps the rule it was queued with."""
        if policy_id not in self._by_id:
            name, rule = conn.execute("SELECT name, rule FROM policy WHERE id = %s", (policy_id,)).fetchone()
            rule = dict(rule)
            self._by_id[policy_id] = Policy(name, rule.pop("type"), {k: float(v) for k, v in rule.items()})
        return self._by_id[policy_id]


# -- reference rows ---------------------------------------------------------


def ensure_reference(conn, config: Config) -> Context:
    spec = config.checker
    with conn.transaction():
        conn.execute(
            "INSERT INTO checker (name, provider, model, input_schema, questions, questions_sha256)"
            " VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT DO NOTHING",
            (spec.name, spec.provider, spec.model, spec.input_schema, Jsonb(spec.questions), spec.questions_sha256))
        checker_id = conn.execute(
            "SELECT id FROM checker WHERE name = %s AND provider = %s AND model = %s AND input_schema = %s"
            " AND questions_sha256 = %s",
            (spec.name, spec.provider, spec.model, spec.input_schema, spec.questions_sha256)).fetchone()[0]
        policy_ids = {}
        for p in config.policies.values():
            conn.execute("INSERT INTO policy (name, rule, rule_sha256) VALUES (%s, %s, %s) ON CONFLICT DO NOTHING",
                         (p.name, Jsonb(p.rule), p.rule_sha256))
            policy_ids[p.name] = conn.execute("SELECT id FROM policy WHERE name = %s AND rule_sha256 = %s",
                                              (p.name, p.rule_sha256)).fetchone()[0]
    return Context(config, checker_id, policy_ids)
