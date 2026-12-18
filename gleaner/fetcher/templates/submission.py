"""Template-owned metadata and request-level policy for one set of exports."""

from dataclasses import dataclass
from typing import Optional


@dataclass(frozen=True)
class Submission:
    metadata: dict
    items: list[dict]
    override: Optional[str] = None

    def __post_init__(self):
        if not isinstance(self.metadata, dict) or self.override not in (None, "force_include", "force_exclude"):
            raise ValueError("invalid Checker request metadata or override")
        for item in self.items:
            if (set(item) != {"aid", "metadata"} or type(item["aid"]) is not int
                    or not isinstance(item["metadata"], dict)):
                raise ValueError("expected an aid and metadata per Checker item")


def with_origins(run, candidates, *, override=None, **item_fields):
    """Keep the standard provenance for templates that want it."""
    metadata = dict(run_id=run["run_id"], template=run["template"])
    items = [
        dict(aid=int(aid), metadata=dict(metadata, instance_id=run["instance_id"],
                                        origins=origins, **item_fields))
        for aid, origins in candidates.items()
    ]
    return Submission(metadata, items, override)
