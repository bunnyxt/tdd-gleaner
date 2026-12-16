"""Turn one finished job into a decision. Pure functions, no I/O.

``state`` is the video's current state in the checker: its override and the
last action the checker decided (``include``, ``untrack`` or None when the
checker has never changed it). Every outcome is a decision, including
``none``; only ``include`` and ``untrack`` are written to the message table.
"""

from typing import NamedTuple, Optional

from .config import Policy


# Reasons that carry no content verdict. A later request may try again.
FAILURE_REASONS = ("unavailable", "fetch_failed", "judge_failed")


class State(NamedTuple):
    override: Optional[str] = None  # force_include, force_exclude or None
    last_action: Optional[str] = None


class Outcome(NamedTuple):
    action: str  # include, untrack, none
    reason: str


def decide(kind: str, override: Optional[str], state: State, snapshot_status: str,
           judgment_status: Optional[str], probabilities: Optional[dict], policy: Policy) -> Outcome:
    if kind == "override":
        # The force flag decides; the fetch and judgment are kept as a record only.
        return Outcome("include", "force_include") if override == "force_include" else Outcome("untrack", "force_exclude")

    judged = snapshot_status == "ok" and judgment_status == "ok"
    if kind == "new":
        if state.override is not None:  # the override job decides
            return Outcome("none", "override_blocks")
        if state.last_action == "untrack":
            return Outcome("none", "already_untracked")  # only force_include can restore
        if not judged:
            return _failure(snapshot_status)
        if policy.verdict(probabilities):
            return Outcome("include" if state.last_action != "include" else "none", "policy_include")
        return Outcome("none", "policy_reject")

    if kind == "stock":
        if state.override is not None:  # the override job decides
            return Outcome("none", "override_blocks")
        if state.last_action == "untrack":
            return Outcome("none", "already_untracked")
        if not judged:
            return _failure(snapshot_status)
        return Outcome("untrack", "policy_stop") if policy.verdict(probabilities) else Outcome("none", "policy_keep")

    raise ValueError(f"unknown job kind {kind!r}")


def _failure(snapshot_status: str) -> Outcome:
    if snapshot_status == "unavailable":
        return Outcome("none", "unavailable")
    if snapshot_status != "ok":
        return Outcome("none", "fetch_failed")
    return Outcome("none", "judge_failed")

