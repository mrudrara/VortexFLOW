# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at https://mozilla.org/MPL/2.0/.

"""Live tap via the bundled `vector tap` CLI (Vector >= 0.55 dropped the
GraphQL tap subscription). A fake `vector` script stands in for the binary so
the subprocess plumbing — event mapping, limit, error surfacing, timeout and
process reaping — is exercised without a running Vector."""

import asyncio
import json
import os
import stat

os.environ.setdefault(
    "VORTEXFLOW_SECRET_KEY",
    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
)

import pytest  # noqa: E402

from app.services import vector_client  # noqa: E402

LOG_LINE = json.dumps(
    {
        "component_id": "parse",
        "component_kind": "transform",
        "component_type": "remap",
        "event": {
            "log": {"message": "hello", "timestamp": "2026-01-01T00:00:00Z", "a": 1}
        },
    }
)


def _fake_vector(tmp_path, body: str) -> str:
    path = tmp_path / "vector"
    path.write_text("#!/bin/sh\n" + body)
    path.chmod(path.stat().st_mode | stat.S_IEXEC)
    return str(path)


@pytest.fixture
def no_guard(monkeypatch):
    async def _ok(api_url: str) -> None:
        return None

    monkeypatch.setattr(vector_client, "_guard_api_url", _ok)


async def _collect(**kw):
    return [
        e
        async for e in vector_client.tap_component("http://vector:8686", "parse", **kw)
    ]


def test_tap_event_maps_log_to_ui_shape():
    ev = vector_client._tap_event(LOG_LINE)
    assert ev["__typename"] == "Log"
    assert ev["componentId"] == "parse"
    assert ev["message"] == "hello"
    assert json.loads(ev["string"]) == {
        "message": "hello",
        "timestamp": "2026-01-01T00:00:00Z",
        "a": 1,
    }


def test_tap_event_maps_metric_and_ignores_junk():
    metric = json.dumps(
        {
            "component_id": "m",
            "event": {"metric": {"name": "up", "kind": "absolute", "gauge": {}}},
        }
    )
    ev = vector_client._tap_event(metric)
    assert ev["__typename"] == "Metric" and ev["name"] == "up"
    assert vector_client._tap_event("not json") is None
    assert vector_client._tap_event('{"event": {}}') is None


def test_tap_streams_events_up_to_limit_and_reaps(tmp_path, monkeypatch, no_guard):
    pidfile = tmp_path / "pid"
    script = (
        f'echo $$ > "{pidfile}"\n'
        "echo \"[tap] Pattern 'parse' successfully matched.\" >&2\n"
        + "".join(f"echo '{LOG_LINE}'\n" for _ in range(5))
        + "exec sleep 30\n"  # single process, like the real binary
    )
    monkeypatch.setattr(
        vector_client.settings, "vector_bin", _fake_vector(tmp_path, script)
    )
    events = asyncio.run(_collect(limit=3))
    kinds = [e["__typename"] for e in events]
    assert kinds.count("Log") == 3
    assert "EventNotification" in kinds
    # The still-sleeping fake binary must have been killed, not leaked.
    pid = int(pidfile.read_text())
    with pytest.raises(ProcessLookupError):
        os.kill(pid, 0)


def test_tap_surfaces_unreachable_api(tmp_path, monkeypatch, no_guard):
    script = (
        'echo "Vector API server isn\'t reachable (http://vector:8686/)." >&2\n'
        "echo '' >&2\nexit 69\n"
    )
    monkeypatch.setattr(
        vector_client.settings, "vector_bin", _fake_vector(tmp_path, script)
    )
    with pytest.raises(vector_client.VectorClientError, match="isn't reachable"):
        asyncio.run(_collect(limit=5))


def test_tap_times_out_when_vector_never_answers(tmp_path, monkeypatch, no_guard):
    monkeypatch.setattr(vector_client, "_TAP_CONNECT_TIMEOUT", 0.5)
    monkeypatch.setattr(
        vector_client.settings, "vector_bin", _fake_vector(tmp_path, "exec sleep 30\n")
    )
    with pytest.raises(vector_client.VectorClientError, match="No response"):
        asyncio.run(_collect(limit=5))


def test_tap_rejects_missing_binary(monkeypatch, no_guard):
    monkeypatch.setattr(vector_client.settings, "vector_bin", "/nonexistent/vector")
    with pytest.raises(vector_client.VectorClientError, match="bundled `vector`"):
        asyncio.run(_collect(limit=1))
