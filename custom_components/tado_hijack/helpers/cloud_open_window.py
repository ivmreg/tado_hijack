"""Auto-clear timeout and backoff tracker for cloud open-window detections."""

from __future__ import annotations

import time
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

from homeassistant.helpers.event import async_call_later

from ..const import (
    CONF_CLOUD_OPEN_WINDOW_TIMEOUT_MIN,
    DEFAULT_CLOUD_OPEN_WINDOW_TIMEOUT_MIN,
    MAX_CLOUD_OPEN_WINDOW_TIMEOUT_MIN,
    MIN_CLOUD_OPEN_WINDOW_TIMEOUT_MIN,
)
from .logging_utils import get_redacted_logger

if TYPE_CHECKING:
    from ..coordinator import TadoDataUpdateCoordinator

_LOGGER = get_redacted_logger(__name__)


def _clamp_timeout_minutes(value: float) -> int:
    """Round and clamp a timeout value to [MIN, MAX] minutes."""
    return max(
        MIN_CLOUD_OPEN_WINDOW_TIMEOUT_MIN,
        min(MAX_CLOUD_OPEN_WINDOW_TIMEOUT_MIN, round(value)),
    )


class CloudOpenWindowTracker:
    """Track cloud open-window holds and suppress lingering cloud flags."""

    def __init__(
        self,
        coordinator: TadoDataUpdateCoordinator,
        *,
        clock: Callable[[], float] = time.monotonic,
        scheduler: Callable[[float, Callable[[object], None]], Callable[[], None]]
        | None = None,
    ) -> None:
        """Initialize the tracker with optional clock/scheduler overrides."""
        self._coordinator = coordinator
        self._clock = clock
        self._scheduler = scheduler or self._default_scheduler
        self._timers: dict[int, Callable[[], None]] = {}
        self._active_since: dict[int, float] = {}
        self._suppressed: set[int] = set()
        self._last_raw_detected: dict[int, bool] = {}

    def _default_scheduler(
        self, delay_s: float, callback_fn: Callable[[object], None]
    ) -> Callable[[], None]:
        return async_call_later(self._coordinator.hass, delay_s, callback_fn)

    def timeout_minutes(self) -> int:
        """Configured auto-clear timeout in minutes (0 disables backoff)."""
        raw = self._coordinator.config_entry.data.get(
            CONF_CLOUD_OPEN_WINDOW_TIMEOUT_MIN,
            DEFAULT_CLOUD_OPEN_WINDOW_TIMEOUT_MIN,
        )
        if raw is None or isinstance(raw, bool):
            return DEFAULT_CLOUD_OPEN_WINDOW_TIMEOUT_MIN
        try:
            minutes = float(raw)
        except TypeError, ValueError:
            return DEFAULT_CLOUD_OPEN_WINDOW_TIMEOUT_MIN
        return _clamp_timeout_minutes(minutes)

    async def async_set_timeout_minutes(self, minutes: float) -> None:
        """Persist auto-clear timeout (0 = disabled) and reconcile active holds."""
        stored = _clamp_timeout_minutes(float(minutes))
        entry = self._coordinator.config_entry
        self._coordinator.hass.config_entries.async_update_entry(
            entry,
            data={**entry.data, CONF_CLOUD_OPEN_WINDOW_TIMEOUT_MIN: stored},
        )
        self._reconcile_timeout(stored)
        self._coordinator.async_update_listeners()

    def note_zone_poll(self, zone_states: dict[str, Any]) -> None:
        """Update per-zone detection holds from a freshly polled zoneStates map."""
        timeout_min = self.timeout_minutes()
        timeout_s = float(timeout_min * 60)
        now = self._clock()

        for zone_key, state in zone_states.items():
            try:
                zone_id = int(zone_key)
            except TypeError, ValueError:
                continue

            raw_detected = bool(getattr(state, "open_window_detected", False))
            has_open_window_attr = getattr(state, "open_window_attr", None) is not None
            self._last_raw_detected[zone_id] = raw_detected

            if timeout_min <= 0:
                continue

            if has_open_window_attr:
                # Active cloud Open Window session manages its own timer.
                # Suppress a lingering openWindowDetected from the same episode.
                self._cancel_timer(zone_id)
                self._active_since.pop(zone_id, None)
                if raw_detected:
                    self._suppressed.add(zone_id)
                else:
                    self._suppressed.discard(zone_id)
                continue

            if not raw_detected:
                self._suppressed.discard(zone_id)
                if (
                    started_at := self._active_since.get(zone_id)
                ) is not None and now - started_at >= timeout_s:
                    self._expire_zone(zone_id, notify=False)
                continue

            if zone_id in self._suppressed:
                continue

            if (started_at := self._active_since.get(zone_id)) is not None:
                if now - started_at >= timeout_s:
                    self._expire_zone(zone_id, notify=False)
                continue

            self._active_since[zone_id] = now
            self._arm_timer(zone_id, timeout_s)
            _LOGGER.debug(
                "Cloud open window hold started for zone %s (%d min)",
                zone_id,
                timeout_min,
            )

        if timeout_min <= 0:
            self._clear_all_holds()

    def is_open(self, zone_id: int, state: Any | None) -> bool:
        """Return whether cloud_open_window should report ON for this zone."""
        if state is None:
            return False
        if getattr(state, "open_window_attr", None) is not None:
            return True
        timeout_min = self.timeout_minutes()
        if timeout_min <= 0:
            return bool(getattr(state, "open_window_detected", False))
        started_at = self._active_since.get(zone_id)
        if started_at is None:
            return False
        if self._clock() - started_at >= float(timeout_min * 60):
            self._expire_zone(zone_id, notify=False)
            return False
        return True

    def shutdown(self) -> None:
        """Cancel all timers and clear tracked state."""
        self._clear_all_holds()
        self._last_raw_detected.clear()

    def _reconcile_timeout(self, timeout_min: int) -> None:
        if timeout_min <= 0:
            self._clear_all_holds()
            return
        timeout_s = float(timeout_min * 60)
        now = self._clock()
        for zone_id, started_at in list(self._active_since.items()):
            remaining = timeout_s - (now - started_at)
            if remaining <= 0:
                self._expire_zone(zone_id, notify=False)
            else:
                self._arm_timer(zone_id, remaining)

    def _clear_all_holds(self) -> None:
        for zone_id in list(self._timers):
            self._cancel_timer(zone_id)
        self._active_since.clear()
        self._suppressed.clear()

    def _cancel_timer(self, zone_id: int) -> None:
        if unsub := self._timers.pop(zone_id, None):
            unsub()

    def _arm_timer(self, zone_id: int, delay_s: float) -> None:
        self._cancel_timer(zone_id)

        def _fired(_now: object) -> None:
            self._timers.pop(zone_id, None)
            self._on_timeout(zone_id)

        self._timers[zone_id] = self._scheduler(delay_s, _fired)

    def _on_timeout(self, zone_id: int) -> None:
        self._expire_zone(zone_id, notify=True)

    def _expire_zone(self, zone_id: int, *, notify: bool) -> None:
        self._cancel_timer(zone_id)
        if self._active_since.pop(zone_id, None) is None:
            return
        if self._last_raw_detected.get(zone_id, False):
            self._suppressed.add(zone_id)
        _LOGGER.debug(
            "Cloud open window hold expired for zone %s (suppressed=%s)",
            zone_id,
            zone_id in self._suppressed,
        )
        if notify:
            self._coordinator.async_update_listeners()
