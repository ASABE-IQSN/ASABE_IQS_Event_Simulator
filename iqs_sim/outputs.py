"""Where simulated messages go: the ingest service, a CAN bus, or the screen."""
from __future__ import annotations

import json
import os
import queue
import threading
import time
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, Optional
from urllib.parse import urlsplit

import requests

from .messages import Frame, VIN_PGN, requested_pgn, vin_frames

TIMEOUT_S = 2.0
RETRY_WAITS = (0.2, 0.5)
PRODUCTION_DOMAINS = ("iqsconnect.org", "internationalquarterscale.com")

# Agreed in the spec, but a server may not accept them yet.
PROPOSED_PATHS = ("/api/ingest/engine/serial", "/api/ingest/pylon", "/api/ingest/device/status")


@dataclass
class Message:
    device: str
    path: str
    # Called for every attempt, so `age_ms` is right on a retry too.
    build: Callable[[], Dict[str, Any]]
    on_reply: Optional[Callable[[Dict[str, Any]], None]] = None


class PrintSink:
    """Prints each message instead of sending it."""

    def send(self, message: Message) -> None:
        print(f"{message.device:20} {message.path}  {json.dumps(message.build())}")

    def busy(self, device: str) -> bool:
        return False

    def close(self) -> bool:
        return True


class NullSink(PrintSink):
    def send(self, message: Message) -> None:
        pass


def is_production(url: str) -> bool:
    host = (urlsplit(url).hostname or "").rstrip(".").lower()
    return any(host == d or host.endswith("." + d) for d in PRODUCTION_DOMAINS)


def key_for(device: str) -> str:
    """The device's own key if there is one, otherwise the shared one."""
    own = os.environ.get("IQS_INGEST_KEY_" + device.upper(), "")
    return (own or os.environ.get("IQS_INGEST_KEY", "")).strip()


class HttpSink:
    """Posts messages, with one queue and one connection for each device.

    A slow reply holds up only the device that sent it, as it would on site.
    """

    def __init__(self, base_url: str):
        self.base_url = base_url.rstrip("/")
        self.accepted: Counter = Counter()
        self.failed: Counter = Counter()    # (path, reason) -> count
        self.missing: set = set()           # proposed paths this server doesn't have
        self._queues: Dict[str, queue.Queue] = {}
        self._threads: Dict[str, threading.Thread] = {}
        self._lock = threading.Lock()
        self._closing = threading.Event()

    def check(self) -> None:
        """Raise requests.RequestException if nothing answers at the address."""
        requests.get(self.base_url + "/health", timeout=5, allow_redirects=False)

    def send(self, message: Message) -> None:
        if message.device not in self._queues:
            self._queues[message.device] = queue.Queue()
            thread = threading.Thread(target=self._work, args=(message.device,), daemon=True)
            self._threads[message.device] = thread
            thread.start()
        self._queues[message.device].put(message)

    def busy(self, device: str) -> bool:
        waiting = self._queues.get(device)
        return waiting is not None and waiting.unfinished_tasks > 0

    def _work(self, device: str) -> None:
        session = requests.Session()
        key = key_for(device)
        if key:
            session.headers["X-Ingest-Key"] = key
        waiting = self._queues[device]
        while True:
            message = waiting.get()
            try:
                if message is None:
                    return
                if message.path not in self.missing:
                    self._post(session, message)
            except Exception as error:  # keep the device sending
                self._fail(message.path, f"simulator error: {error!r}")
            finally:
                waiting.task_done()

    def _post(self, session: requests.Session, message: Message) -> None:
        reason = ""
        for wait in (*RETRY_WAITS, None):
            try:
                # Redirects are refused so a key never goes to another address.
                reply = session.post(self.base_url + message.path, json=message.build(),
                                     timeout=TIMEOUT_S, allow_redirects=False)
            except requests.RequestException as error:
                reason = type(error).__name__
            else:
                if reply.status_code == 200:
                    with self._lock:
                        self.accepted[message.path] += 1
                    if message.on_reply:
                        try:
                            body = reply.json()
                        except ValueError:
                            body = None
                        if isinstance(body, dict):
                            message.on_reply(body)
                    return
                reason = f"HTTP {reply.status_code}"
                if reply.status_code == 404 and message.path in PROPOSED_PATHS:
                    with self._lock:
                        self.missing.add(message.path)
                    return
                if reply.status_code < 500:
                    break  # sending the same thing again won't help
            if wait is None or self._closing.is_set():
                break
            time.sleep(wait)
        self._fail(message.path, reason)

    def _fail(self, path: str, reason: str) -> None:
        with self._lock:
            self.failed[path, reason] += 1
            first = self.failed[path, reason] == 1
        if first:
            print(f"! {path}: {reason}")

    def close(self, wait_s: float = 10.0) -> bool:
        """Send what is left, print a summary, and say whether it all arrived."""
        for waiting in self._queues.values():
            waiting.put(None)
        deadline = time.monotonic() + wait_s
        unsent = 0
        for device, thread in self._threads.items():
            thread.join(max(0.0, deadline - time.monotonic()))
            if thread.is_alive():
                self._closing.set()
                # One unfinished task is the None put above.
                unsent += self._queues[device].unfinished_tasks - 1
        with self._lock:
            print("\nAccepted by the server:")
            for path, count in sorted(self.accepted.items()):
                print(f"  {count:6}  {path}")
            for path in sorted(self.missing):
                print(f"  this server doesn't have {path} yet (404)")
            for (path, reason), count in sorted(self.failed.items()):
                print(f"  FAILED {count} x {path}: {reason}")
            if unsent:
                print(f"  NOT SENT: {unsent} messages were still waiting")
            return not self.failed and not unsent


# --- CAN ---------------------------------------------------------------------

DEFAULT_CHANNELS = {
    "socketcan": ("can0", "can1"),
    "udp_multicast": ("239.74.163.2", "239.74.163.3"),
}

ENGINE_UDP_PORT = 43114  # the sled uses python-can's default, 43113


def is_virtual_can(interface: str, channel: str) -> bool:
    if interface in ("virtual", "udp_multicast"):
        return True
    return interface == "socketcan" and Path("/sys/devices/virtual/net", channel).exists()


class CanSink:
    """Puts frames on the sled bus and the engine bus, and answers serial requests."""

    def __init__(self, interface: str, sled_channel: str, engine_channel: str):
        import can  # only needed with --can

        self._can = can
        # Multicast groups on one port hear each other, so the engine gets its own.
        engine_options = {"port": ENGINE_UDP_PORT} if interface == "udp_multicast" else {}
        self._sled = can.Bus(interface=interface, channel=sled_channel, bitrate=250000)
        try:
            # On one channel both use one adapter. Their IDs differ, so they can share a bus.
            self._engine = self._sled if engine_channel == sled_channel else can.Bus(
                interface=interface, channel=engine_channel, bitrate=250000, **engine_options)
        except Exception:
            self._sled.shutdown()
            raise
        self.serial: Optional[str] = None  # None while no engine is connected
        self.sent = 0
        self.errors = 0
        self._stop = threading.Event()
        self._send_lock = threading.Lock()
        self._thread = threading.Thread(target=self._answer_requests, daemon=True)
        self._thread.start()

    def send_sled(self, frame: Frame) -> None:
        self._send(self._sled, frame)

    def send_engine(self, frame: Frame) -> None:
        self._send(self._engine, frame)

    def _send(self, bus: Any, frame: Frame) -> None:
        with self._send_lock:
            try:
                bus.send(self._can.Message(arbitration_id=frame[0], data=frame[1], is_extended_id=True))
                self.sent += 1
            except self._can.CanError as error:
                self.errors += 1
                if self.errors == 1:
                    print(f"! CAN: {error}")

    def _answer_requests(self) -> None:
        while not self._stop.is_set():
            try:
                request = self._engine.recv(0.1)
            except self._can.CanError as error:
                self.errors += 1
                print(f"! CAN: stopped answering serial requests: {error}")
                return
            if request is None or requested_pgn(request.arbitration_id, request.data) != VIN_PGN:
                continue
            serial = self.serial
            if serial is None:
                continue
            for frame in vin_frames(serial):
                self.send_engine(frame)
                self._stop.wait(0.05)  # J1939 wants 50 ms between broadcast packets

    def close(self) -> bool:
        self._stop.set()
        self._thread.join(2)
        self._sled.shutdown()
        if self._engine is not self._sled:
            self._engine.shutdown()
        print(f"\nCAN frames sent: {self.sent}" + (f", FAILED: {self.errors}" if self.errors else ""))
        return self.errors == 0
