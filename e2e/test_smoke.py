"""End-to-end smoke test: a real Home Assistant server writing to a real TimescaleDB.

Run with ``make e2e-test``. The tests run in order against one stack, which is
created from scratch and always removed. All entities are synthetic.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Iterator
import json
import os
from pathlib import Path
import secrets
import subprocess
import time
from typing import Any
import urllib.error
import urllib.parse
import urllib.request

import asyncpg
import pytest

COMPOSE_FILE = Path(__file__).parent / "docker-compose.yml"
HA_URL = "http://127.0.0.1:18123"
DB_HOST, DB_PORT = "127.0.0.1", 15432
DOMAIN = "timescaledb_exporter"

START_TIMEOUT = 180.0
WRITE_TIMEOUT = 30.0

ROWS_SQL = """
SELECT s.state, s.state_numeric, s.context_id, s.origin, a.attributes::text AS attributes
FROM ha_states s
LEFT JOIN ha_state_attributes a USING (attributes_id)
WHERE s.entity_id = $1
ORDER BY s.time
"""


class RowsNotWritten(Exception):
    """The expected rows did not reach ha_states in time."""


# Migration V008 changed ha_states, but the writer still uses the v1 INSERT until
# WP2 (docs/IMPROVEMENT_PLAN.md). Strict: once WP2 lands these tests pass, which
# fails the run until this marker is removed.
needs_v2_writer = pytest.mark.xfail(
    raises=RowsNotWritten, reason="the writer does not support schema v2 yet (WP2)"
)


def poll[T](check: Callable[[], T | None], timeout: float, what: str) -> T:
    """Call ``check`` until it returns a truthy value or ``timeout`` seconds pass."""
    deadline = time.monotonic() + timeout
    while True:
        if result := check():
            return result
        if time.monotonic() > deadline:
            raise TimeoutError(f"Timed out after {timeout:.0f}s waiting for {what}")
        time.sleep(0.5)


class Stack:
    """The Docker Compose stack and clients for its two services."""

    def __init__(self) -> None:
        """Generate the credentials for this run."""
        self.db_password = secrets.token_urlsafe(24)
        self.token: str | None = None

    def compose(self, *args: str, check: bool = True, timeout: float = 120) -> None:
        """Run a docker compose command on the e2e project."""
        subprocess.run(
            ["docker", "compose", "-f", str(COMPOSE_FILE), *args],
            check=check,
            timeout=timeout,
            env={**os.environ, "E2E_DB_PASSWORD": self.db_password},
        )

    def down(self) -> None:
        """Remove the containers, network and volumes."""
        self.compose("down", "--volumes", "--remove-orphans")

    def request(self, method: str, path: str, body: Any = None, *, form: bool = False) -> Any:
        """Call the Home Assistant HTTP API and return the decoded JSON."""
        headers = {}
        data = None
        if form:
            data = urllib.parse.urlencode(body).encode()
        elif body is not None:
            data = json.dumps(body).encode()
            headers["Content-Type"] = "application/json"
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        request = urllib.request.Request(HA_URL + path, data=data, headers=headers, method=method)
        # The first config flow request can be slow: it installs the requirements.
        with urllib.request.urlopen(request, timeout=120) as response:
            return json.load(response)

    def try_get(self, path: str) -> Any:
        """GET ``path``, or return None while the server is not ready for it."""
        try:
            return self.request("GET", path)
        except urllib.error.HTTPError as err:
            if err.code in (404, 502, 503):
                return None
            raise
        except (OSError, json.JSONDecodeError):
            return None

    def wait_until_running(self) -> None:
        """Wait until Home Assistant has finished starting."""
        poll(
            lambda: (self.try_get("/api/config") or {}).get("state") == "RUNNING",
            START_TIMEOUT,
            "Home Assistant to finish starting",
        )

    def wait_until_entry_loaded(self) -> None:
        """Wait until the exporter's only config entry is loaded."""
        path = f"/api/config/config_entries/entry?domain={DOMAIN}"
        poll(
            lambda: [entry["state"] for entry in self.try_get(path) or []] == ["loaded"],
            START_TIMEOUT,
            "the config entry to load",
        )

    def set_state(self, entity_id: str, state: str, attributes: dict[str, Any]) -> str:
        """Set a synthetic entity's state and return the context id of the change."""
        result = self.request(
            "POST", f"/api/states/{entity_id}", {"state": state, "attributes": attributes}
        )
        return result["context"]["id"]

    def fetch(self, sql: str, *args: Any) -> list[asyncpg.Record]:
        """Run a query on TimescaleDB."""

        async def _fetch() -> list[asyncpg.Record]:
            conn = await asyncpg.connect(
                host=DB_HOST,
                port=DB_PORT,
                user="postgres",
                password=self.db_password,
                database="homeassistant",
                timeout=10,
            )
            try:
                return await conn.fetch(sql, *args, timeout=10)
            finally:
                await conn.close()

        return asyncio.run(_fetch())

    def wait_for_rows(self, entity_id: str, count: int) -> list[asyncpg.Record]:
        """Wait until ``entity_id`` has ``count`` rows in ha_states."""

        def check() -> list[asyncpg.Record] | None:
            rows = self.fetch(ROWS_SQL, entity_id)
            return rows if len(rows) >= count else None

        try:
            return poll(check, WRITE_TIMEOUT, f"{count} row(s) for {entity_id}")
        except TimeoutError as err:
            raise RowsNotWritten(str(err)) from err


@pytest.fixture(scope="module")
def stack() -> Iterator[Stack]:
    """Start a clean stack, and remove it whatever happens."""
    stack = Stack()
    stack.down()  # leftovers from a run that was killed
    try:
        # Generous: the first run pulls the images.
        stack.compose("up", "--detach", "--wait", timeout=900)
        yield stack
    finally:
        try:
            stack.compose("logs", "--no-color", "--tail", "200", check=False)
        finally:
            stack.down()


def test_setup_through_config_flow(stack: Stack) -> None:
    """Onboard a new server and add the integration like a user would."""
    poll(lambda: stack.try_get("/api/onboarding"), START_TIMEOUT, "the onboarding API")

    client_id = f"{HA_URL}/"
    user = stack.request(
        "POST",
        "/api/onboarding/users",
        {
            "client_id": client_id,
            "name": "E2E",
            "username": "e2e",
            "password": secrets.token_urlsafe(24),
            "language": "en",
        },
    )
    token = stack.request(
        "POST",
        "/auth/token",
        {"grant_type": "authorization_code", "code": user["auth_code"], "client_id": client_id},
        form=True,
    )
    stack.token = token["access_token"]
    stack.wait_until_running()

    form = stack.request("POST", "/api/config/config_entries/flow", {"handler": DOMAIN})
    assert (form["type"], form["step_id"]) == ("form", "user")

    result = stack.request(
        "POST",
        f"/api/config/config_entries/flow/{form['flow_id']}",
        {
            "host": "timescaledb",
            "port": 5432,
            "database": "homeassistant",
            "username": "postgres",
            "password": stack.db_password,
            "ssl": False,
        },
    )
    assert result["type"] == "create_entry", result.get("errors")

    stack.wait_until_entry_loaded()


@needs_v2_writer
def test_state_change_is_written(stack: Stack) -> None:
    """State changes made through the API reach ha_states and ha_state_attributes."""
    entity_id = "sensor.e2e_temperature"
    attributes = {
        "friendly_name": "E2E temperature",
        "unit_of_measurement": "°C",
        "nested": {"list": [1, 2.5, None]},
    }
    contexts = [stack.set_state(entity_id, state, attributes) for state in ("21.5", "on")]

    rows = stack.wait_for_rows(entity_id, 2)

    assert [(r["state"], r["state_numeric"], r["context_id"], r["origin"]) for r in rows] == [
        ("21.5", 21.5, contexts[0], "live"),
        ("on", None, contexts[1], "live"),
    ]
    assert [json.loads(r["attributes"] or "null") for r in rows] == [attributes, attributes]


def test_reconnects_after_restart(stack: Stack) -> None:
    """The integration loads again by itself after a Home Assistant restart."""
    stack.compose("restart", "homeassistant")
    stack.wait_until_running()
    stack.wait_until_entry_loaded()


@needs_v2_writer
def test_state_change_is_written_after_restart(stack: Stack) -> None:
    """New state changes are still written after the restart."""
    entity_id = "sensor.e2e_after_restart"
    context = stack.set_state(entity_id, "42", {"friendly_name": "E2E after restart"})

    (row,) = stack.wait_for_rows(entity_id, 1)

    assert (row["state"], row["state_numeric"], row["context_id"]) == ("42", 42.0, context)
    assert json.loads(row["attributes"] or "null") == {"friendly_name": "E2E after restart"}
