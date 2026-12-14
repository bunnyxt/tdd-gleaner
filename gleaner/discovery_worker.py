"""Bounded HTTPS transport for ranking files and listing workers."""

import os
import re
import socket
from http.client import HTTPException
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

from .discovery_sources import API

LIMIT = 4 * 1024 * 1024


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def get(url, headers):
    opener = build_opener(ProxyHandler({}), NoRedirect())
    try:
        response = opener.open(Request(url, headers=headers), timeout=20)
    except HTTPError as error:
        response = error
    except URLError as error:
        if isinstance(error.reason, (socket.timeout, TimeoutError)):
            raise TimeoutError("request timed out") from None
        raise
    with response:
        try:
            return response.code, response.read(LIMIT + 1)
        except (OSError, HTTPException):
            if response.code >= 400:
                return response.code, b""
            raise


def transport_label(transport):
    return transport.id if isinstance(transport, DiscoveryWorker) else "direct"


def discovery_transport(config):
    """Resolve listing transport at startup, outside candidate discovery."""
    if "issues" in config:
        return get
    settings = config.get("worker")
    if settings is None:
        endpoint = os.environ.get("DISCOVERY_WORKER_URL")
        if not endpoint:
            raise ValueError("configure a listing worker URL in the runtime environment")
        settings = {"url": endpoint, "id": "listing"}
    return DiscoveryWorker(settings)


class DiscoveryWorker:
    def __init__(self, config):
        if not isinstance(config, dict) or set(config) != {"id", "url"}:
            raise ValueError("expected worker id and url")
        self.id = config["id"]
        if not isinstance(self.id, str) or not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", self.id):
            raise ValueError("invalid public worker id")
        url = config["url"]
        if not isinstance(url, str) or not re.fullmatch(r"https://[a-zA-Z0-9.-]+/?", url):
            raise ValueError("expected an HTTPS worker root URL")
        self.url = url.rstrip("/") + "/"
        self.token = os.environ.get("DISCOVERY_WORKER_TOKEN", "")
        if not re.fullmatch(r"[0-9a-f]{64}", self.token):
            raise ValueError("missing or invalid DISCOVERY_WORKER_TOKEN")

    def __call__(self, url, headers):
        endpoint, query = url.split("?", 1)
        if endpoint == API + "web-interface/wbi/search/type":
            route = "search-wbi"
        elif endpoint in (API + "web-interface/search/type", API + "series/recArchivesByKeywords"):
            route = ""
        else:
            raise ValueError("unsupported listing endpoint")
        # Keep the original query, including empty parameters and encoded keywords.
        # Add the secret only to the outbound request, never to the run record.
        outgoing = {"User-Agent": headers["User-Agent"], "Authorization": "Bearer " + self.token}
        try:
            return get(self.url + route + "?" + query, outgoing)
        except (socket.timeout, TimeoutError):
            raise TimeoutError("worker timed out") from None
        except (OSError, HTTPException, ValueError) as exc:
            raise WorkerError(type(exc).__name__) from None


class WorkerError(OSError):
    pass
