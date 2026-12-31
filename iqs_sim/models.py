"""How the sled, tractor and load toad behave. Pure calculation, no I/O."""
from __future__ import annotations

import math
import random
from typing import Dict, List, Optional, Sequence, Tuple

FPS_PER_MPH = 5280 / 3600
MPS_PER_MPH = 0.44704


def engine_values(rpm: float, load: float, runtime: float) -> Dict[str, float]:
    """Believable engine readings. `load` is 0 to 1, `runtime` is seconds since start."""
    on = rpm > 0
    warm = 1 - math.exp(-runtime / 120)
    return {
        "eng_speed": rpm,
        "eng_percent_torque": 10 + 85 * load if on else 0,
        "percent_load": 12 + 85 * load if on else 0,
        "throttle_pos": 20 + 80 * load if on else 0,
        "fuel_level": max(5.0, 90 - runtime / 60),
        "coolant_temp": 60 + 28 * warm,
        "oil_temp": 55 + 40 * warm,
        "oil_press": 280 + 60 * load if on else 0,
        "turbo_boost_press": 90 * load,
        "fuel_rate": 1.2 + 7.5 * load if on else 0,
    }


class Pull:
    """One pull: the sled resets, is pulled until the tractor stalls, and stops.

    The sled reports `stopped` about a second before it is actually still, so a
    server that finishes a pull on the state alone gets caught.
    """

    RESET_S = 5.0
    STOPPED_S = 5.0
    TOP_FPS = 11.0
    BRAKE = 4.0  # ft/s²
    PAUSE_S = 4.0

    def __init__(self, distance: float, rng: random.Random, pause: bool = False):
        self.target = distance
        self.rng = rng
        self.state = "resetting"
        self.distance = self.speed = self.force = 0.0
        self.load = 0.1
        self.done = False
        self.reset_s = self.RESET_S
        self._in_state = 0.0
        self._pause_left = self.PAUSE_S if pause else 0.0

    def _enter(self, state: str) -> None:
        self.state, self._in_state = state, 0.0

    def step(self, dt: float) -> None:
        self._in_state += dt
        if self.state == "resetting":
            if self._in_state >= self.reset_s:
                self._enter("pulling")
        elif self.state == "pulling":
            self._pull(dt)
        else:
            self.speed = max(0.0, self.speed - self.BRAKE * dt)
            self.distance += self.speed * dt
            self.force = max(0.0, self.force - 3000 * dt)
            self.load = 0.1
            if self.speed == 0 and self._in_state >= self.STOPPED_S:
                self.done = True

    def _pull(self, dt: float) -> None:
        part = self.distance / self.target
        if part >= 0.5 and self._pause_left > 0:
            wanted = 0.0
            if self.speed == 0:
                self._pause_left -= dt
        else:
            wanted = max(1.0, self.TOP_FPS * math.sqrt(max(0.0, 1 - part ** 4)))
        change = max(-self.BRAKE * dt, min(self.BRAKE * dt, wanted - self.speed))
        self.speed = max(0.0, self.speed + change)
        self.distance += self.speed * dt
        moving = min(1.0, self.speed / 3)
        self.force = max(0.0, moving * (900 + 2100 * part + self.rng.uniform(-60, 60)))
        self.load = 0.1 + 0.9 * moving * (0.4 + 0.6 * part)
        if self.distance + self.speed ** 2 / (2 * self.BRAKE) >= self.target:
            self._enter("stopped")


Sample = Tuple[float, float, float, float]  # seconds, ft, ft/s, lbf


class RecordedPull(Pull):
    """A pull played back from saved readings."""

    def __init__(self, samples: Sequence[Sample]):
        if not samples:
            raise ValueError("that pull has no saved readings")
        super().__init__(max(s[1] for s in samples), random.Random())
        self.samples: List[Sample] = sorted(samples)
        self._start = self.samples[0][0]
        self._next = 0

    def _pull(self, dt: float) -> None:
        while (self._next < len(self.samples)
               and self.samples[self._next][0] - self._start <= self._in_state):
            _, self.distance, self.speed, self.force = self.samples[self._next]
            self._next += 1
        self.load = min(1.0, 0.1 + self.force / 3500)
        if self._next == len(self.samples):
            self.speed = 0.0  # don't coast past the recorded distance
            self._enter("stopped")


class Durability:
    """Laps of a 100 m course with four evenly spaced pylons, towing the load toad."""

    LAP_M = 100.0
    PYLONS = (1, 2, 3, 4)
    WAIT_S = 5.0       # engine running before it drives off
    AFTER_S = 5.0
    FAULT_S = 10.0

    def __init__(self, clock_s: float, rng: random.Random,
                 engine_off: bool = False, engine_lost: bool = False):
        self.clock_s = clock_s
        self.rng = rng
        self.position = -5.0       # metres from pylon 1
        self.speed = 0.0           # mph
        self.pressure = 0.0
        self.engine_on = self.engine_connected = True
        self.laps = 0
        self.first_pass: Optional[float] = None
        self.elapsed = 0.0
        self.done = False
        self._passed = 0
        self._off_at = clock_s * 0.5 if engine_off else None
        self._lost_at = clock_s * 0.25 if engine_lost else None

    @property
    def clock_running(self) -> bool:
        return self.first_pass is not None and self.remaining > 0

    @property
    def remaining(self) -> float:
        if self.first_pass is None:
            return self.clock_s
        return max(0.0, self.clock_s - (self.elapsed - self.first_pass))

    @property
    def load(self) -> float:
        return min(1.0, 0.1 + self.pressure / 2600)

    def _fault(self, at: Optional[float]) -> bool:
        if at is None or self.first_pass is None:
            return False
        return at <= self.elapsed - self.first_pass < at + self.FAULT_S

    def step(self, dt: float) -> List[int]:
        """Move on by `dt` seconds. Returns the pylons passed on the way."""
        self.elapsed += dt
        self.engine_on = not self._fault(self._off_at)
        self.engine_connected = not self._fault(self._lost_at)
        finished = self.first_pass is not None and self.remaining == 0
        if self.elapsed < self.WAIT_S or finished or not self.engine_on:
            wanted = 0.0
        else:
            wanted = 4.0 + 0.5 * math.sin(self.elapsed / 7)
        self.speed += max(-2 * dt, min(1.5 * dt, wanted - self.speed))
        self.speed = max(0.0, self.speed)
        self.position += self.speed * MPS_PER_MPH * dt
        self.pressure = 0.0 if self.speed < 0.1 else (
            1500 + 350 * math.sin(self.elapsed / 11) + self.rng.uniform(-40, 40))
        passed = []
        while self.position >= self._passed * self.LAP_M / len(self.PYLONS):
            passed.append(self.PYLONS[self._passed % len(self.PYLONS)])
            if self._passed == 0:
                self.first_pass = self.elapsed
            elif self._passed % len(self.PYLONS) == 0:
                self.laps += 1
            self._passed += 1
        if finished and self.elapsed - self.first_pass >= self.clock_s + self.AFTER_S:
            self.done = True
        return passed
