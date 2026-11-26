# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at https://mozilla.org/MPL/2.0/.

"""
Vector API client.

Vector exposes these on its API port (default :8686):
  GET  /health          — liveness
  POST /graphql         — topology, component metrics (Vector <= 0.54 only)
  gRPC                  — Vector >= 0.55 replaced GraphQL with a gRPC API

Live tap goes through the bundled `vector tap` CLI (see ``tap_component``), so
it works with whichever Vector version the backend image bundles. Topology and
per-component metrics still use GraphQL and fail against Vector >= 0.55.

The API is read-only. Config changes are made by writing YAML files to the
watched config directory (local mode) or via the VortexFlow agent (agent
mode) — not through the Vector API.

All functions take a base api_url (e.g. "http://localhost:8686") and return
typed dicts. They raise VectorClientError on connection/timeout failures so
callers can surface a clean "unreachable" state rather than a 500.
"""

import asyncio
import json
import logging
import os
import shutil
import ssl
import tempfile
from collections.abc import AsyncGenerator
from typing import Any, Optional
from urllib.parse import urlparse

import httpx

from app.core.config import settings
from app.core.netutil import assert_resolved_host_public

log = logging.getLogger("vortexflow.vector")

_TIMEOUT = httpx.Timeout(5.0, connect=3.0)


async def _guard_api_url(api_url: str) -> None:
    """SSRF guard for a server-initiated outbound call: resolve the host and
    reject loopback / link-local targets (cloud-metadata etc.). Enforced here at
    call time because a DNS name resolving to an internal address, or an alt IP
    encoding, slips past the input-time literal validator. Raises ValueError."""
    await assert_resolved_host_public(urlparse(api_url).hostname or "")


def _ssl_context(tls_verify: bool, tls_ca_cert: Optional[str]) -> bool | ssl.SSLContext:
    """Build an httpx-compatible SSL context from instance TLS settings."""
    if not tls_verify:
        return False
    if tls_ca_cert:
        ctx = ssl.create_default_context()
        ctx.load_verify_locations(cadata=tls_ca_cert)
        return ctx
    return True  # httpx default — verify using system CAs


# GraphQL query: fetch all component IDs, types, and their inputs
_TOPOLOGY_QUERY = """
query Topology {
  components {
    ... on Source {
      componentId
      componentType
      outputs { outputId receivedEventsThroughput sentEventsThroughput }
    }
    ... on Transform {
      componentId
      componentType
      inputs { componentId }
      outputs { outputId receivedEventsThroughput sentEventsThroughput }
    }
    ... on Sink {
      componentId
      componentType
      inputs { componentId }
      receivedEventsThroughput
    }
  }
}
"""

# Simpler query just for health check — avoids topology parse on ping
_VERSION_QUERY = """
query Version {
  meta { versionString }
}
"""


class VectorClientError(Exception):
    pass


async def get_health(
    api_url: str,
    tls_verify: bool = True,
    tls_ca_cert: Optional[str] = None,
) -> dict[str, Any]:
    """
    Fetch Vector health endpoint. Returns:
      { reachable: bool, vector_version: str|None, uptime_seconds: float|None, error: str|None }
    """
    try:
        await _guard_api_url(api_url)
        async with httpx.AsyncClient(
            timeout=_TIMEOUT, verify=_ssl_context(tls_verify, tls_ca_cert)
        ) as client:
            r = await client.get(f"{api_url}/health")
            r.raise_for_status()
            data = r.json()
            return {
                "reachable": True,
                "vector_version": data.get("version"),
                "uptime_seconds": data.get("uptimeSecs"),
                "error": None,
            }
    except httpx.TimeoutException:
        return {
            "reachable": False,
            "vector_version": None,
            "uptime_seconds": None,
            "error": "Connection timed out",
        }
    except httpx.ConnectError:
        return {
            "reachable": False,
            "vector_version": None,
            "uptime_seconds": None,
            "error": "Connection refused",
        }
    except Exception as e:
        return {
            "reachable": False,
            "vector_version": None,
            "uptime_seconds": None,
            "error": str(e),
        }


async def get_topology(
    api_url: str,
    tls_verify: bool = True,
    tls_ca_cert: Optional[str] = None,
) -> dict[str, Any]:
    """
    Fetch component topology from Vector GraphQL API.
    Returns raw components list or raises VectorClientError.
    """
    try:
        await _guard_api_url(api_url)
        async with httpx.AsyncClient(
            timeout=_TIMEOUT, verify=_ssl_context(tls_verify, tls_ca_cert)
        ) as client:
            r = await client.post(
                f"{api_url}/graphql",
                json={"query": _TOPOLOGY_QUERY},
                headers={"Content-Type": "application/json"},
            )
            r.raise_for_status()
            body = r.json()
            if "errors" in body:
                raise VectorClientError(f"GraphQL errors: {body['errors']}")
            return body.get("data", {})
    except VectorClientError:
        raise
    except httpx.TimeoutException as e:
        raise VectorClientError("Vector API timed out") from e
    except httpx.ConnectError as e:
        raise VectorClientError("Cannot connect to Vector API") from e
    except Exception as e:
        raise VectorClientError(str(e)) from e


async def get_component_metrics(
    api_url: str,
    component_id: str,
    tls_verify: bool = True,
    tls_ca_cert: Optional[str] = None,
) -> Optional[dict[str, Any]]:
    """
    Fetch per-component throughput metrics. Returns None if unreachable.
    """
    query = """
    query ComponentMetrics($id: String!) {
      component(componentId: $id) {
        ... on Source {
          componentId
          outputs { receivedEventsThroughput sentEventsThroughput sentBytesThroughput }
        }
        ... on Transform {
          componentId
          outputs { receivedEventsThroughput sentEventsThroughput }
        }
        ... on Sink {
          componentId
          receivedEventsThroughput
        }
      }
    }
    """
    try:
        await _guard_api_url(api_url)
        async with httpx.AsyncClient(
            timeout=_TIMEOUT, verify=_ssl_context(tls_verify, tls_ca_cert)
        ) as client:
            r = await client.post(
                f"{api_url}/graphql",
                json={"query": query, "variables": {"id": component_id}},
                headers={"Content-Type": "application/json"},
            )
            r.raise_for_status()
            body = r.json()
            return body.get("data", {}).get("component")
    except Exception as e:
        log.warning("Failed to fetch metrics for %s: %s", component_id, e)
        return None


# ── Live tap ──────────────────────────────────────────────────────────────────
# Vector 0.55 replaced the GraphQL API (and its graphql-ws tap subscription) with
# gRPC, so the old subscription gets `application/grpc` back from any current
# Vector. Rather than vendoring Vector's protobufs, tap through the bundled
# `vector` binary's own `vector tap` client, which always speaks the API of the
# Vector version it ships with — keep the bundled binary in step with the fleet
# (the backend image's VECTOR_VERSION build arg).
#
# Its output is re-shaped into the event dicts the UI already consumes
# (`__typename` / `componentId` / `message` / `string`), so the SSE contract and
# the Live Tap UI are unchanged.

_TAP_MAX_SECONDS = 120  # hard cap on one tap session
_TAP_CONNECT_TIMEOUT = 10.0  # no output at all within this → unreachable
_TAP_LINE_LIMIT = 2**20  # max bytes per event line read from the subprocess
_TAP_TYPENAMES = {"log": "Log", "metric": "Metric", "trace": "Trace"}


def _resolve_vector_bin() -> Optional[str]:
    vector_bin = settings.vector_bin or "vector"
    resolved = shutil.which(vector_bin)
    if resolved:
        return resolved
    if os.path.isabs(vector_bin) and os.path.exists(vector_bin):
        return vector_bin
    return None


def _tap_event(line: str) -> Optional[dict[str, Any]]:
    """Map one `vector tap --meta --format json` line to the UI's event shape.

    Input:  {"component_id", "component_kind", "component_type",
             "event": {"log"|"metric"|"trace": {...}}}
    Output: {"__typename": "Log"|"Metric"|"Trace", "componentId", ...,
             "string": <the event as JSON text>}
    Returns None for anything that isn't a tapped event."""
    try:
        rec = json.loads(line)
    except json.JSONDecodeError:
        return None
    if not isinstance(rec, dict) or not isinstance(rec.get("event"), dict):
        return None
    event = rec["event"]
    kind = next((k for k in _TAP_TYPENAMES if k in event), None)
    if kind is None:
        return None
    body = event[kind]
    out: dict[str, Any] = {
        "__typename": _TAP_TYPENAMES[kind],
        "componentId": rec.get("component_id"),
        "componentKind": rec.get("component_kind"),
        "componentType": rec.get("component_type"),
        "string": json.dumps(body),
    }
    if isinstance(body, dict):
        out["timestamp"] = body.get("timestamp")
        if kind == "log":
            out["message"] = body.get("message")
        elif kind == "metric":
            out["name"] = body.get("name")
            out["kind"] = body.get("kind")
    return out


async def tap_component(
    api_url: str,
    component_id: str,
    limit: int = 50,
    tls_verify: bool = True,
    tls_ca_cert: Optional[str] = None,
) -> AsyncGenerator[dict[str, Any], None]:
    """
    Stream live output events from Vector component(s) via `vector tap`.

    ``component_id`` may be a comma-separated list of ids / glob patterns (the
    before/after compare taps a transform's inputs). Yields UI-shaped event
    dicts, plus ``EventNotification`` dicts for tap's own pattern-match notices.
    Stops after ``limit`` sampled events, after ``_TAP_MAX_SECONDS``, or when the
    caller closes the generator — the subprocess is always reaped.
    Raises VectorClientError if the tap can't start or Vector is unreachable.
    """
    try:
        await _guard_api_url(api_url)
    except ValueError as e:  # SSRF guard rejection (blocked/unresolvable host)
        raise VectorClientError(str(e)) from e
    if urlparse(api_url).scheme == "https" and not tls_verify:
        raise VectorClientError(
            "Live tap can't skip TLS verification (`vector tap` has no such "
            "option); add the instance's CA certificate instead."
        )
    vector_bin = _resolve_vector_bin()
    if not vector_bin:
        raise VectorClientError(
            "Live tap needs the bundled `vector` binary on the server; not found."
        )
    patterns = ",".join(p.strip() for p in component_id.split(",") if p.strip())

    env = {**os.environ, "VECTOR_LOG": "error"}
    ca_path: Optional[str] = None
    if tls_ca_cert:
        # Best-effort custom-CA trust for an https Vector API: `vector tap` has
        # no CA flag, but its OpenSSL honours SSL_CERT_FILE.
        fd, ca_path = tempfile.mkstemp(prefix="vf-tap-ca-", suffix=".pem")
        with os.fdopen(fd, "w") as fh:
            fh.write(tls_ca_cert)
        env["SSL_CERT_FILE"] = ca_path

    try:
        proc = await asyncio.create_subprocess_exec(
            vector_bin,
            "tap",
            "--url",
            api_url,
            "--outputs-of",
            patterns or component_id,
            "--format",
            "json",
            "--meta",
            "--interval",
            "500",
            "--limit",
            str(limit),
            "--no-reconnect",
            "--duration-ms",
            str(_TAP_MAX_SECONDS * 1000),
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=env,
            limit=_TAP_LINE_LIMIT,
        )
    except OSError as e:
        if ca_path:
            os.unlink(ca_path)
        raise VectorClientError(f"Could not start vector tap: {e}") from e

    # Events arrive on stdout; tap's "[tap] Pattern … matched" notices and any
    # connection error arrive on stderr. Pump both into one queue.
    queue: asyncio.Queue[tuple[str, Optional[str]]] = asyncio.Queue()

    async def _pump(stream: Optional[asyncio.StreamReader], tag: str) -> None:
        try:
            if stream is not None:
                async for raw in stream:
                    await queue.put((tag, raw.decode(errors="replace").rstrip()))
        except ValueError:  # a line longer than _TAP_LINE_LIMIT
            log.warning("vector tap: dropped an oversized %s line", tag)
        finally:
            await queue.put((tag, None))

    pumps = [
        asyncio.create_task(_pump(proc.stdout, "out")),
        asyncio.create_task(_pump(proc.stderr, "err")),
    ]
    loop = asyncio.get_running_loop()
    deadline = loop.time() + _TAP_MAX_SECONDS + 5
    received = 0
    open_streams = 2
    saw_output = False
    stderr_lines: list[str] = []
    try:
        while open_streams and received < limit:
            remaining = deadline - loop.time()
            if remaining <= 0:
                break
            wait = remaining if saw_output else min(remaining, _TAP_CONNECT_TIMEOUT)
            try:
                tag, line = await asyncio.wait_for(queue.get(), wait)
            except asyncio.TimeoutError:
                if not saw_output:
                    raise VectorClientError(
                        f"No response from the Vector API at {api_url} "
                        f"within {int(_TAP_CONNECT_TIMEOUT)}s"
                    ) from None
                break
            if line is None:
                open_streams -= 1
                continue
            if not line.strip():
                continue
            saw_output = True
            if tag == "out":
                event = _tap_event(line)
                if event is not None:
                    yield event
                    received += 1
            elif line.startswith("[tap]"):
                yield {"__typename": "EventNotification", "message": line}
            else:
                stderr_lines.append(line.strip())

        if not open_streams and received == 0:
            rc = await proc.wait()
            if rc != 0:
                raise VectorClientError(
                    stderr_lines[0] if stderr_lines else f"vector tap exited {rc}"
                )
    finally:
        if proc.returncode is None:
            proc.kill()
        try:
            # Reap the process, then let the readers drain to EOF: that closes
            # the pipes and the subprocess transport (no leaked fds / zombie on
            # client disconnect). Cancelling them first would leave both open.
            await asyncio.wait_for(proc.wait(), 2)
            await asyncio.wait_for(asyncio.gather(*pumps, return_exceptions=True), 2)
        except (asyncio.TimeoutError, asyncio.CancelledError):
            pass
        finally:
            for task in pumps:
                task.cancel()
        if ca_path:
            try:
                os.unlink(ca_path)
            except OSError:
                pass
