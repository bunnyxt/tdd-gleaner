"""Local POSIX coordination for independently scheduled discovery processes."""

import fcntl
from contextlib import contextmanager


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
