"""IAM-authenticated discovery transport. Only public query parameters leave the client."""

import base64
import json
import re
from urllib.parse import parse_qsl

from .discovery_sources import API
from .util import canonical_json


class DiscoveryWorker:
    def __init__(self, config, client=None):
        self.id = config["id"]
        if not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", self.id):
            raise ValueError("invalid public worker id")
        self.function = config["function"]
        if not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", self.function):
            raise ValueError("expected a function name")
        if client is None:
            import boto3
            from botocore.config import Config

            client = boto3.client("lambda", region_name=config["region"], config=Config(
                connect_timeout=5, read_timeout=20, retries={"total_max_attempts": 1}))
        self.client = client

    def __call__(self, url, headers):
        endpoint, query = url.split("?", 1)
        route = {API + "web-interface/search/type": "keyword",
                 API + "series/recArchivesByKeywords": "uploader"}[endpoint]
        payload = dict(route=route, headers={"User-Agent": headers["User-Agent"]},
                       queryStringParameters=dict(parse_qsl(query, keep_blank_values=True)))
        try:
            reply = self.client.invoke(FunctionName=self.function, InvocationType="RequestResponse",
                                       Payload=canonical_json(payload).encode())
            with reply["Payload"] as stream:
                if reply.get("FunctionError") or reply["StatusCode"] != 200:
                    raise ValueError
                result = json.loads(stream.read())
            status = result["statusCode"]
            if type(status) is not int or (status == 200 and result.get("isBase64Encoded") is not True):
                raise ValueError
            return status, base64.b64decode(result["body"], validate=True)
        except Exception as exc:
            # SDK errors can contain private configuration or signed request details.
            raise WorkerError(type(exc).__name__) from None


class WorkerError(OSError):
    pass
