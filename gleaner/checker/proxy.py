"""Send model requests through a SOCKS5 proxy.

Some hosts cannot reach the model provider directly. The checker can send
model requests, and only those, through a SOCKS5 proxy such as one opened
with ``ssh -R`` from a machine that can. Names are resolved by the proxy
(``socks5h``), and TLS runs end to end between the checker and the provider,
so the proxy never sees request contents or credentials.
"""

import http.client
import re
import socket
import ssl
import struct
from typing import Dict, Tuple
from urllib.parse import urlsplit

from ..lab.providers import HttpResult, Transport, _kept

PROXY_PATTERN = re.compile(r"socks5h://([A-Za-z0-9.\-]+|\[[0-9A-Fa-f:]+\]):(\d{1,5})")


class ProxyError(OSError):
    """The SOCKS5 proxy refused or broke the connection."""


class ProxyUnavailable(Exception):
    """No stream to the provider could be opened through the proxy.

    Raised instead of returning a failed result: the request never reached the
    provider, so it says nothing about the video and must not use up its tries.
    """


def parse_proxy(value: str) -> Tuple[str, int]:
    match = PROXY_PATTERN.fullmatch(value)
    if not match or not 0 < int(match.group(2)) < 65536:
        raise ValueError("expected socks5h://host:port")
    return match.group(1).strip("[]"), int(match.group(2))


def _recv_exact(sock: socket.socket, size: int) -> bytes:
    data = b""
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk:
            raise ProxyError("proxy closed the connection")
        data += chunk
    return data


def open_tunnel(proxy: Tuple[str, int], host: str, port: int, timeout: float) -> socket.socket:
    """Open a TCP stream to ``host:port`` through a SOCKS5 proxy, no authentication."""
    sock = socket.create_connection(proxy, timeout=timeout)
    try:
        sock.sendall(b"\x05\x01\x00")
        if _recv_exact(sock, 2) != b"\x05\x00":
            raise ProxyError("proxy requires an unsupported authentication method")
        name = host.encode("idna")
        if len(name) > 255:
            raise ProxyError("host name too long")
        sock.sendall(b"\x05\x01\x00\x03" + bytes([len(name)]) + name + struct.pack(">H", port))
        version, reply, _, address_type = _recv_exact(sock, 4)
        if version != 5 or reply != 0:
            raise ProxyError(f"proxy refused the connection (reply {reply})")
        if address_type == 1:
            _recv_exact(sock, 4 + 2)
        elif address_type == 4:
            _recv_exact(sock, 16 + 2)
        elif address_type == 3:
            _recv_exact(sock, _recv_exact(sock, 1)[0] + 2)
        else:
            raise ProxyError(f"proxy sent an unknown address type {address_type}")
        return sock
    except BaseException:
        sock.close()
        raise


def socks_transport(proxy_url: str) -> Transport:
    """A model transport like ``http_transport``, through ``socks5h://host:port``."""
    proxy = parse_proxy(proxy_url)

    def send(url: str, headers: Dict[str, str], body: bytes, timeout: float) -> HttpResult:
        parts = urlsplit(url)
        secure = parts.scheme == "https"
        host = parts.hostname or ""
        port = parts.port or (443 if secure else 80)
        path = (parts.path or "/") + (f"?{parts.query}" if parts.query else "")
        try:
            sock = open_tunnel(proxy, host, port, timeout)
        except OSError as exc:  # refused, unreachable, handshake or CONNECT failure, timeout
            raise ProxyUnavailable(f"{type(exc).__name__}: {exc}") from None
        connection = http.client.HTTPConnection(host, port, timeout=timeout)
        try:
            connection.sock = sock  # closed in finally even if the TLS handshake fails
            if secure:
                connection.sock = ssl.create_default_context().wrap_socket(sock, server_hostname=host)
            connection.request("POST", path, body=body, headers=headers)
            response = connection.getresponse()
            return HttpResult(response.status, response.read(), _kept(response.headers))
        except (socket.timeout, TimeoutError) as exc:
            return HttpResult(None, error="timeout", error_detail=type(exc).__name__)
        except (OSError, http.client.HTTPException) as exc:
            return HttpResult(None, error="transport", error_detail=f"{type(exc).__name__}: {exc}")
        finally:
            connection.close()

    return send
