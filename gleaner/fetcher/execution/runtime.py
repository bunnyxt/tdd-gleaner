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
            raise AlreadyRunning("instance already running") from None
        yield


@contextmanager
def runtime(root, owner):
    home = root / owner["instance_id"]
    identity = dict(instance_id=owner["instance_id"], template=owner["template"])
    with instance_lock(home):
        binding = home / "identity.json"
        if binding.exists():
            current = json.loads(binding.read_text(encoding="utf8"))
            # Old homes use the same ID under an earlier field name.
            if not any(current == {key: owner["instance_id"], "template": owner["template"]}
                       for key in ("instance_id", "fetcher_id", "runner_id")):
                raise ValueError("instance_id already bound to a different template")
        else:
            if (home / "state.sqlite").exists():
                raise ValueError("unbound instance state")
            binding.write_text(canonical_json(identity), encoding="utf8")
        yield home
