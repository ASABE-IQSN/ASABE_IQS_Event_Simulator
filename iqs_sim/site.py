"""The simulated site: each class stands in for the programs around one run."""
from __future__ import annotations

import time
import uuid
from typing import Any, Callable, Dict, List, Optional

from . import messages as m
from .models import FPS_PER_MPH, Durability, Pull, engine_values
from .outputs import CanSink, Message

SERIAL_EVERY_S = 10.0
CHECK_IN_EVERY_S = 10.0


class Every:
    """True once per period, without drifting."""

    def __init__(self, period: float):
        self.period = period
        self._next = 0.0

    def due(self, t: float) -> bool:
        if t < self._next:
            return False
        self._next = max(self._next + self.period, t - self.period)
        return True


class Site:
    """What every run shares: how to post, and which devices to leave out."""

    def __init__(self, http: Any, can: Optional[CanSink] = None, skip: tuple = (),
                 rate_hz: float = 10.0, now: Callable[[], float] = time.time,
                 log: Callable[[str], None] = print):
        self.http, self.can, self.skip = http, can, skip
        self.rate_hz, self.now, self.log = rate_hz, now, log

    def post(self, device: str, path: str, body: Dict[str, Any]) -> None:
        self.post_built(device, path, lambda: body)

    def post_built(self, device: str, path: str, build: Callable[[], Dict[str, Any]],
                   on_reply: Optional[Callable[[Dict[str, Any]], None]] = None) -> None:
        if not device.startswith(tuple(self.skip)):
            self.http.send(Message(device, "/api/ingest/" + path, build, on_reply))


class CheckIn:
    """A program's device check-in, every 10 seconds."""

    def __init__(self, site: Site, device: str):
        self.site, self.device, self._due = site, device, Every(CHECK_IN_EVERY_S)

    def tick(self, t: float) -> None:
        if self._due.due(t):
            self.site.post(self.device, "device/status", {
                "device": self.device, "version": "simulator", "ok": True,
                "message": "", "details": {"simulated": True}})


class SerialReport:
    """Reports the engine serial on connecting, and every 10 seconds after."""

    def __init__(self, site: Site, device: str, location: str, serial: str):
        self.site, self.device, self.location, self.serial = site, device, location, serial
        self._due: Optional[Every] = None
        self._answer: Any = None

    def tick(self, t: float, connected: bool = True) -> None:
        if not connected:
            self._due = None
            return
        if self._due is None:
            self._due = Every(SERIAL_EVERY_S)
        if self._due.due(t):
            read_at = self.site.now()
            self.site.post_built(self.device, "engine/serial", lambda: {
                "device": self.device, "location": self.location, "serial": self.serial,
                "age_ms": max(0, round((self.site.now() - read_at) * 1000))}, self._on_reply)

    def _on_reply(self, reply: Dict[str, Any]) -> None:
        answer = (reply.get("team_name"), reply.get("expected"))
        if answer != self._answer:
            self._answer = answer
            self.site.log(f"[{self.location}] serial {self.serial}: "
                          f"team {answer[0]}, expected {answer[1]}")


class EngineDecode:
    """An engine on the engine bus, and the program that reads it."""

    def __init__(self, site: Site, location: str, serial: str):
        self.site = site
        self.serial = serial
        self._check_in = CheckIn(site, "engine_decode")
        self._report = SerialReport(site, "engine_decode", location, serial)
        self._fast, self._slow = Every(1 / site.rate_hz), Every(1.0)
        self._latest: Dict[str, Optional[float]] = dict.fromkeys(m.ENGINE_FIELDS)

    def tick(self, t: float, rpm: float, load: float, connected: bool = True) -> None:
        self._check_in.tick(t)
        self._report.tick(t, connected)
        if self.site.can:
            self.site.can.serial = self.serial if connected else None
        if not connected:
            self._latest = dict.fromkeys(m.ENGINE_FIELDS)
            return
        values = engine_values(rpm, load, t)
        if self._fast.due(t):
            self._frame(m.eec1_frame(values))
            # Signals that haven't arrived yet go out as null.
            self.site.post("engine_decode", "engine/data", {**self._latest, "ts": self.site.now()})
        if self._slow.due(t):
            for frame in m.slow_engine_frames(values):
                self._frame(frame)

    def _frame(self, frame: m.Frame) -> None:
        if self.site.can:
            self.site.can.send_engine(frame)
        self._latest.update(m.read_engine(frame))

    def close(self) -> None:
        if self.site.can:
            self.site.can.serial = None


class OldStatus:
    """The live / not live messages performance_manager sends today.

    They need a run that exists in the server's database, so they are only sent
    when a run ID is given. The new run state message replaces them.
    """

    def __init__(self, site: Site, path: str, id_field: str, run_id: Optional[int]):
        self.site, self.path, self.id_field, self.run_id = site, path, id_field, run_id
        self.live = False

    def set(self, live: bool, **extra: Any) -> None:
        if self.run_id is None or (live == self.live and not extra):
            return
        self.live = live
        self.site.post("performance_manager", self.path, {
            self.id_field: self.run_id, "status": int(live), **extra, "ts": self.site.now()})


class PullRun:
    name = "pull"

    def __init__(self, site: Site, model: Pull, serial: str, run_id: Optional[int] = None):
        self.site, self.model = site, model
        self.done = False
        self._t = 0.0
        self._engine = EngineDecode(site, "pull", serial)
        self._check_in = CheckIn(site, "can_parse")
        self._reading = Every(1 / site.rate_hz)
        self._status = OldStatus(site, "pull/status", "pull_id", run_id)
        self._state = ""

    def tick(self, dt: float) -> None:
        self._t += dt
        sled = self.model
        sled.step(dt)
        self._check_in.tick(self._t)
        self._engine.tick(self._t, 1400 + 2200 * sled.load, sled.load)
        if sled.state != self._state:
            self._state = sled.state
            self.site.log(f"[pull] {sled.state} at {sled.distance:.2f} ft")
            self._status.set(sled.state == "pulling")
        if self._reading.due(self._t):
            frame = m.sled_frame(sled.distance, sled.speed, sled.force, self.reported_state)
            if self.site.can:
                self.site.can.send_sled(frame)
            self.site.post("can_parse", "pull/data", {**m.read_sled(frame[1]), "ts": self.site.now()})
        if sled.done:
            self.site.log(f"[pull] finished at {sled.distance:.2f} ft")
            self.close()

    @property
    def reported_state(self) -> str:
        return self.model.state

    def close(self) -> None:
        self.done = True
        self._status.set(False)
        self._engine.close()


class PullRunWithoutState(PullRun):
    """A sled that hasn't been updated, so it reports no state."""

    reported_state = "unknown"


class Pylon:
    """Checks in every second, and keeps each pass until the server has it."""

    def __init__(self, site: Site, number: int):
        self.site, self.number = site, number
        self.device = f"pylon_{number}"
        self.boot_id = uuid.uuid4().hex[:4]
        self._seq = 0
        self._passes: List[Dict[str, Any]] = []
        self._due = Every(1.0)
        self.color: Any = None

    def passed(self, distance_cm: int) -> None:
        self._seq += 1
        self._passes = self._passes + [
            {"seq": self._seq, "at": self.site.now(), "distance_cm": distance_cm}]
        self._report()

    def tick(self, t: float) -> None:
        # Skip a check-in rather than line it up behind one that is still going.
        if self._due.due(t) and not self.site.http.busy(self.device):
            self._report()

    def _report(self) -> None:
        self.site.post_built(self.device, "pylon", self._body, self._on_reply)

    def _body(self) -> Dict[str, Any]:
        now = self.site.now()
        return {"pylon_id": self.number, "boot_id": self.boot_id, "sensor_status": "OK",
                "passes": [{"seq": p["seq"], "age_ms": max(0, round((now - p["at"]) * 1000)),
                            "distance_cm": p["distance_cm"]} for p in self._passes]}

    def _on_reply(self, reply: Dict[str, Any]) -> None:
        acked = reply.get("acked_seq")
        if isinstance(acked, int):
            self._passes = [p for p in self._passes if p["seq"] > acked]
        if reply.get("color") != self.color:
            self.color = reply.get("color")
            self.site.log(f"[pylon {self.number}] color {self.color}")


class DurabilityRun:
    name = "durability"

    def __init__(self, site: Site, model: Durability, serial: str, run_id: Optional[int] = None):
        self.site, self.model = site, model
        self.done = False
        self._engine = EngineDecode(site, "durability", serial)
        self._check_in = CheckIn(site, "can_parse")
        self._pylons = {n: Pylon(site, n) for n in model.PYLONS}
        self._reading, self._clock = Every(1 / site.rate_hz), Every(0.5)
        self._status = OldStatus(site, "durability/status", "run_id", run_id)
        self._note = ""

    def tick(self, dt: float) -> None:
        toad = self.model
        laps = toad.laps
        passed = toad.step(dt)
        t = toad.elapsed
        for number in passed:
            self._pylons[number].passed(round(toad.rng.uniform(150, 280)))
        for pylon in self._pylons.values():
            pylon.tick(t)
        self._check_in.tick(t)
        rpm = 1500 + 1800 * toad.load if toad.engine_on else 0.0
        self._engine.tick(t, rpm, toad.load if toad.engine_on else 0.0, toad.engine_connected)
        if self._reading.due(t):
            frame = m.load_toad_frame(toad.pressure, 60 * toad.speed * FPS_PER_MPH, toad.speed)
            if self.site.can:
                self.site.can.send_sled(frame)
            self.site.post("can_parse", "load_toad", {**m.read_load_toad(frame[1]), "ts": self.site.now()})
        if self._clock.due(t):
            self.site.post("lap_counter", "durability/clock", {
                "lap_count": toad.laps, "time_remaining": round(toad.remaining, 2),
                "clock_running": toad.clock_running, "ts": self.site.now()})
        self._tell(toad)
        live = toad.remaining > 0
        if toad.laps != laps or live != self._status.live:
            self._status.set(live, current_lap=toad.laps,
                             elapsed_time=round(toad.clock_s - toad.remaining, 1))
        if toad.done:
            self.site.log(f"[durability] finished with {toad.laps} laps")
            self.close()

    def _tell(self, toad: Durability) -> None:
        note = ("engine off" if not toad.engine_on else
                "engine connection lost" if not toad.engine_connected else
                "clock running" if toad.clock_running else
                "time is up" if toad.first_pass is not None else "waiting for the first pass")
        if note != self._note:
            self._note = note
            self.site.log(f"[durability] {note}, {toad.laps} laps")

    def close(self) -> None:
        self.done = True
        self._status.set(False)
        self._engine.close()


class ManeuverabilityRun:
    """Only the dongle reports anything. An operator starts and stops these runs."""

    name = "maneuverability"

    def __init__(self, site: Site, duration_s: float, serial: str, run_id: Optional[int] = None):
        self.site, self.duration_s = site, duration_s
        self.done = False
        self._t = 0.0
        self._report = SerialReport(site, "man_dongle", "maneuverability", serial)
        self._status = OldStatus(site, "maneuverability/status", "run_id", run_id)
        site.log(f"[maneuverability] dongle connected for {duration_s:g} seconds")

    def tick(self, dt: float) -> None:
        self._t += dt
        self._report.tick(self._t)
        self._status.set(True)
        if self._t >= self.duration_s:
            self.site.log("[maneuverability] finished")
            self.close()

    def close(self) -> None:
        self.done = True
        self._status.set(False)


def play(runs: List[Any], step_s: float = 0.02, clock: Callable[[], float] = time.monotonic,
         sleep: Callable[[float], None] = time.sleep) -> None:
    """Play runs side by side in real time until they are all done."""
    last = clock()
    try:
        while any(not run.done for run in runs):
            sleep(step_s)
            now = clock()
            for run in runs:
                if not run.done:
                    run.tick(now - last)
            last = now
    finally:
        for run in runs:
            if not run.done:
                run.close()
