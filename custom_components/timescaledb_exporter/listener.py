"""State change event listener for Home Assistant."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from homeassistant.const import EVENT_STATE_CHANGED, STATE_UNAVAILABLE, STATE_UNKNOWN
from homeassistant.core import Event, HomeAssistant, State, callback

from .const import Origin
from .db.writer import StateChange, TimescaleExporter, parse_state_numeric

if TYPE_CHECKING:
    from collections.abc import Callable

_LOGGER = logging.getLogger(__name__)


def state_change_from_state(
    state: State, *, is_state_change: bool | None, origin: Origin = Origin.LIVE
) -> StateChange:
    """Build the queue item for a Home Assistant state."""
    context = state.context
    return StateChange(
        time=state.last_updated,
        entity_id=state.entity_id,
        state=state.state,
        state_numeric=parse_state_numeric(state.state),
        attributes=dict(state.attributes) if state.attributes else {},
        context_id=context.id if context else None,
        is_state_change=is_state_change,
        origin=origin,
        context_user_id=context.user_id if context else None,
        context_parent_id=context.parent_id if context else None,
    )


def async_setup_listener(
    hass: HomeAssistant,
    exporter: TimescaleExporter,
    ignore_initial_unavailable: Callable[[], bool] | None = None,
    *,
    is_excluded: Callable[[str], bool] | None = None,
) -> Callable[[], None]:
    """Register a listener for the state changes of entities that aren't excluded.

    While ``ignore_initial_unavailable()`` is true, an entity's first state is
    dropped if it's unavailable or unknown (startup noise, WP6).

    Returns an unsubscribe callback.
    """

    @callback
    def _state_changed_listener(event: Event) -> None:
        """Handle a state change event."""
        new_state = event.data.get("new_state")
        if new_state is None:
            # Entity was removed
            return

        entity_id: str = event.data["entity_id"]

        if is_excluded is not None and is_excluded(entity_id):
            return

        old_state = event.data.get("old_state")
        if (
            old_state is None
            and new_state.state in (STATE_UNAVAILABLE, STATE_UNKNOWN)
            and ignore_initial_unavailable is not None
            and ignore_initial_unavailable()
        ):
            return

        exporter.enqueue(
            state_change_from_state(
                new_state,
                is_state_change=old_state is None or old_state.state != new_state.state,
            )
        )

    unsub = hass.bus.async_listen(EVENT_STATE_CHANGED, _state_changed_listener)
    _LOGGER.debug("State change listener registered")
    return unsub
