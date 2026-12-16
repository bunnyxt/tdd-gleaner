"""Local POSIX coordination for independently scheduled discovery processes."""

import fcntl
import json
from contextlib import contextmanager

from ...util import canonical_json


class AlreadyRunning(ValueError):
    pass


@contextmanager
def instance_lock(home):
    home.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (home / "run.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise AlreadyRunning("fetcher already running") from None
        yield


@contextmanager
def runtime(root, owner):
    runner_id = owner.get("runner_id") or owner["fetcher_id"]
    home = root / runner_id
    identity = dict(runner_id=runner_id, template=owner["template"])
    with instance_lock(home):
        binding = home / "identity.json"
        if binding.exists():
            current = json.loads(binding.read_text(encoding="utf8"))
            legacy = dict(fetcher_id=runner_id, template=owner["template"])
            if current not in (identity, legacy):
                raise ValueError("runner_id already bound to a different template")
        else:
            if (home / "state.sqlite").exists():
                raise ValueError("unbound fetcher state")
            binding.write_text(canonical_json(identity), encoding="utf8")
        yield home
