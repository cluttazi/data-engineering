"""Live Salesforce sink: OAuth client credentials + composite sObject upsert.

UNVERIFIED: never run against a real org, and the API details are written from
memory (Salesforce documentation is not reachable from the build sandbox). The
tests drive it through a fake transport.

Guard rails, because this is the one path that leaves the machine:

* ``https`` to a ``*.salesforce.com`` host only, certificate verification on.
* Redirects are refused: ``urllib`` would otherwise replay the bearer token to
  wherever it was pointed.
* Credentials come from the environment only, are kept out of ``repr``, and
  error messages carry status and error codes, never bodies or headers.
"""

from __future__ import annotations

import json
import os
import ssl
import urllib.error
import urllib.request
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urlencode, urlsplit

from pipelines.reverse_etl.salesforce import (
    EXTERNAL_ID,
    SOBJECT,
    Record,
    RecordResult,
    request_body,
)

API_VERSION = "v61.0"
HOST_SUFFIX = ".salesforce.com"
ENV_URL = "SALESFORCE_INSTANCE_URL"
ENV_CLIENT_ID = "SALESFORCE_CLIENT_ID"
ENV_CLIENT_SECRET = "SALESFORCE_CLIENT_SECRET"
TIMEOUT_S = 30

# (method, url, headers, body) -> (status, body)
Transport = Callable[[str, str, Mapping[str, str], bytes], tuple[int, bytes]]


class SalesforceError(RuntimeError):
    """A request failed as a whole (bad system, so it raises)."""


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args: Any, **kwargs: Any) -> None:
        return None


def urllib_transport(
    method: str, url: str, headers: Mapping[str, str], body: bytes
) -> tuple[int, bytes]:
    opener = urllib.request.build_opener(
        _NoRedirect, urllib.request.HTTPSHandler(context=ssl.create_default_context())
    )
    request = urllib.request.Request(url, data=body, headers=dict(headers), method=method)
    try:
        with opener.open(request, timeout=TIMEOUT_S) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as error:
        return error.code, error.read()
    except urllib.error.URLError as error:
        raise SalesforceError(f"{method} {url}: {error.reason}") from None


def instance_url(raw: str) -> str:
    """Validate and normalize the org URL (``https://<org>.my.salesforce.com``)."""
    parts = urlsplit(raw.strip())
    host = (parts.hostname or "").lower()
    if parts.scheme != "https" or not host.endswith(HOST_SUFFIX):
        raise SalesforceError(f"{ENV_URL} must be an https://*{HOST_SUFFIX} URL")
    if parts.netloc.lower() != host or parts.path not in ("", "/") or parts.query or parts.fragment:
        raise SalesforceError(f"{ENV_URL} must be just the org URL (no user, port or path)")
    return f"https://{host}"


def _error_code(body: bytes) -> str:
    """The error code from a Salesforce error body, never the free text."""
    try:
        payload = json.loads(body)
        first = payload[0] if isinstance(payload, list) else payload
        return str(first.get("errorCode") or first.get("error") or "unknown")
    except (ValueError, AttributeError, IndexError):
        return "unknown"


@dataclass
class LiveSink:
    url: str
    client_id: str = field(repr=False)
    client_secret: str = field(repr=False)
    transport: Transport = field(default=urllib_transport, repr=False)
    _token: str = field(default="", init=False, repr=False)

    def __post_init__(self) -> None:
        self.url = instance_url(self.url)

    @property
    def name(self) -> str:
        """Ledger key: per org, so switching orgs re-sends everything."""
        return "live_" + self.url.removeprefix("https://")

    @classmethod
    def from_env(cls) -> LiveSink:
        missing = [n for n in (ENV_URL, ENV_CLIENT_ID, ENV_CLIENT_SECRET) if not os.environ.get(n)]
        if missing:
            raise SalesforceError(f"--live needs these environment variables: {missing}")
        return cls(os.environ[ENV_URL], os.environ[ENV_CLIENT_ID], os.environ[ENV_CLIENT_SECRET])

    def _access_token(self) -> str:
        if not self._token:
            form = urlencode(
                {
                    "grant_type": "client_credentials",
                    "client_id": self.client_id,
                    "client_secret": self.client_secret,
                }
            ).encode()
            status, body = self.transport(
                "POST",
                f"{self.url}/services/oauth2/token",
                {"Content-Type": "application/x-www-form-urlencoded"},
                form,
            )
            if status != 200:
                raise SalesforceError(f"token request failed: HTTP {status} {_error_code(body)}")
            self._token = str(json.loads(body)["access_token"])
        return self._token

    def send(self, batch: Sequence[Record]) -> list[RecordResult]:
        status, body = self.transport(
            "PATCH",
            f"{self.url}/services/data/{API_VERSION}/composite/sobjects/{SOBJECT}/{EXTERNAL_ID}",
            {
                "Authorization": f"Bearer {self._access_token()}",
                "Content-Type": "application/json",
            },
            json.dumps(request_body(batch)).encode(),
        )
        if status != 200:
            raise SalesforceError(f"upsert failed: HTTP {status} {_error_code(body)}")
        results = []
        for item in json.loads(body):
            codes = ",".join(str(e.get("statusCode", "unknown")) for e in item.get("errors", []))
            results.append(RecordResult(success=bool(item.get("success")), error=codes))
        return results
