"""Fetch a single complete evocalrank issue."""

from ..base import BaseService, InvalidResponse


class EvocalrankService(BaseService):
    paths = {"get_rank": "/data/rank_data/{issue}.json"}
    base_url = "https://www.evocalrank.com"

    def get_rank(self, issue):
        """Read one issue without interpreting sections or filtering rows."""
        if type(issue) is not int or issue < 1:
            raise ValueError("expected a positive issue number")

        def validate(data):
            if not isinstance(data, dict) or type(data.get("ranknum")) is not int or data["ranknum"] != issue:
                raise InvalidResponse("issue_mismatch")

        path = self.paths["get_rank"].format(issue=issue)
        return self._get("get_rank", {}, validate, path=path)
