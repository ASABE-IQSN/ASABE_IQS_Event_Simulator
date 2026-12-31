import random
import threading
import time
from collections import defaultdict
from http.server import BaseHTTPRequestHandler, HTTPServer
import json

import can
import pytest

from iqs_sim import cli, messages as m
from iqs_sim.models import Durability, Pull, RecordedPull
from iqs_sim.outputs import CanSink, HttpSink, Message, is_production, is_virtual_can
from iqs_sim.site import (DurabilityRun, ManeuverabilityRun, PullRun, PullRunWithoutState, Site,
                          play)


class FakeTime:
    def __init__(self):
        self.t = 1_800_000_000.0

    def __call__(self):
        return self.t

    def sleep(self, seconds):
        self.t += seconds


class Recorder:
    """Takes every message at once, and acknowledges pylon passes."""

    def __init__(self, ack=True):
        self.sent = defaultdict(list)
        self.ack = ack

    def send(self, message):
        body = message.build()
        self.sent[message.path.removeprefix("/api/ingest/")].append(body)
        if self.ack and message.path.endswith("/pylon") and body["passes"]:
            message.on_reply({"ok": True, "acked_seq": body["passes"][-1]["seq"], "color": [0, 255, 0]})

    def busy(self, device):
        return False


class FakeCan:
    def __init__(self):
        self.serial, self.sled, self.engine = None, [], []

    def send_sled(self, frame):
        self.sled.append(frame)

    def send_engine(self, frame):
        self.engine.append(frame)


def simulate(make, ack=True, skip=()):
    clock, http, can = FakeTime(), Recorder(ack), FakeCan()
    site = Site(http, can, skip, now=clock, log=lambda text: None)
    play([make(site)], clock=clock, sleep=clock.sleep)
    return http.sent, can


def in_order(values):
    return [v for i, v in enumerate(values) if i == 0 or v != values[i - 1]]


def pull(**options):
    return Pull(200, random.Random(1), **options)


# --- Messages ---------------------------------------------------------------

def test_sled_frame_matches_the_spec():
    can_id, data = m.sled_frame(123.45, 9, 2500.5, "pulling")
    assert can_id == 0
    assert data == bytes([0x39, 0x30, 9, 0, 0xAD, 0x61, 2, 0])
    assert m.read_sled(data) == {
        "distance": 123.45, "speed_mph": 6.14, "speed": 0.9, "force": 2500.5, "sled_state": "pulling"}


def test_serial_goes_out_as_a_j1939_broadcast():
    header, *packets = m.vin_frames("ABC123")
    assert header == (0x1CECFF00, bytes([0x20, 18, 0, 3, 0xFF, 0xEC, 0xFE, 0]))
    payload = b"".join(data[1:] for _, data in packets)[:18]
    assert [data[0] for _, data in packets] == [1, 2, 3]
    assert payload.strip(b"\0") == b"ABC123"


@pytest.mark.parametrize("bad", ["", "X" * 19, "é", " A", "A\n"])
def test_bad_serials_are_refused(bad):
    with pytest.raises(ValueError):
        m.check_serial(bad)


# --- Runs -------------------------------------------------------------------

def test_pull_goes_through_every_state_and_stops():
    sent, can = simulate(lambda s: PullRun(s, pull(), "ABC123"))
    readings = sent["pull/data"]
    assert in_order([r["sled_state"] for r in readings]) == ["resetting", "pulling", "stopped"]
    distances = [r["distance"] for r in readings]
    assert distances == sorted(distances)
    assert distances[-1] == pytest.approx(200, abs=2)
    # It is still moving when it first reports stopped, then stays at zero.
    stopped = [r["speed"] for r in readings if r["sled_state"] == "stopped"]
    assert stopped[0] > 0 and set(stopped[-20:]) == {0}
    assert max(r["force"] for r in readings) < 6553
    # The bus carries the same readings.
    assert [m.read_sled(data)["distance"] for _, data in can.sled] == distances


def test_pause_keeps_the_sled_pulling():
    sent, _ = simulate(lambda s: PullRun(s, pull(pause=True), "ABC123"))
    readings = sent["pull/data"]
    assert in_order([r["sled_state"] for r in readings]) == ["resetting", "pulling", "stopped"]
    still = [r for r in readings if r["sled_state"] == "pulling" and r["speed"] == 0
             and r["distance"] > 50]
    assert len(still) >= 35  # about 4 seconds


def test_sled_without_a_state():
    sent, can = simulate(lambda s: PullRunWithoutState(s, pull(), "ABC123"))
    assert {r["sled_state"] for r in sent["pull/data"]} == {"unknown"}
    assert {data[6] for _, data in can.sled} == {0}


def test_engine_signals_are_null_until_they_arrive():
    sent, _ = simulate(lambda s: PullRun(s, pull(), "ABC123"))
    first, last = sent["engine/data"][0], sent["engine/data"][-1]
    assert first["eng_speed"] > 0 and first["coolant_temp"] is None
    assert set(last) == {*m.ENGINE_FIELDS, "ts"} and None not in last.values()


def test_serial_repeats_every_ten_seconds():
    sent, _ = simulate(lambda s: ManeuverabilityRun(s, 35, "ABC123"))
    assert list(sent) == ["engine/serial"]
    assert sent["engine/serial"] == [{"device": "man_dongle", "location": "maneuverability",
                                      "serial": "ABC123", "age_ms": 0}] * 4


def durability(clock_s=300, **options):
    return lambda s: DurabilityRun(s, Durability(clock_s, random.Random(1), **options), "ABC123")


def test_durability_laps_match_the_pylon_passes():
    sent, _ = simulate(durability())
    passes = [r["pylon_id"] for r in sent["pylon"] for _ in r["passes"]]
    assert passes[:9] == [1, 2, 3, 4, 1, 2, 3, 4, 1]
    clock = sent["durability/clock"]
    assert clock[-1]["lap_count"] == passes.count(1) - 1 >= 4
    assert clock[0]["time_remaining"] == 300 and not clock[0]["clock_running"]
    assert clock[-1]["time_remaining"] == 0 and not clock[-1]["clock_running"]
    assert any(c["clock_running"] for c in clock)


def test_pylon_keeps_a_pass_until_it_is_acknowledged():
    sent, _ = simulate(durability(60), ack=False)
    reports = [r for r in sent["pylon"] if r["pylon_id"] == 1 and r["passes"]]
    assert reports[0]["passes"][0]["age_ms"] == 0
    assert reports[-1]["passes"][0]["seq"] == 1
    assert reports[-1]["passes"][0]["age_ms"] > 50_000


def test_engine_off_is_not_the_same_as_a_lost_connection():
    off, _ = simulate(durability(engine_off=True))
    assert any(r["eng_speed"] == 0 for r in off["engine/data"])
    assert any(r["speed"] == 0 for r in off["load_toad"][500:-200])

    lost, _ = simulate(durability(engine_lost=True))
    times = [r["ts"] for r in lost["engine/data"]]
    assert max(b - a for a, b in zip(times, times[1:])) == pytest.approx(10, abs=0.3)
    assert all(r["eng_speed"] > 0 for r in lost["engine/data"])
    assert all(r["speed"] > 0 for r in lost["load_toad"][500:-200])


def test_old_status_needs_a_run_id_and_always_ends():
    sent, _ = simulate(lambda s: PullRun(s, pull(), "ABC123"))
    assert "pull/status" not in sent
    sent, _ = simulate(lambda s: PullRun(s, pull(), "ABC123", run_id=7))
    assert [(r["pull_id"], r["status"]) for r in sent["pull/status"]] == [(7, 1), (7, 0)]

    def interrupted(site):
        run = PullRun(site, pull(), "ABC123", run_id=7)
        tick = run.tick
        def stop_midway(dt):
            tick(dt)
            if run.model.distance > 20:
                raise KeyboardInterrupt
        run.tick = stop_midway
        return run
    http = Recorder()
    clock = FakeTime()
    with pytest.raises(KeyboardInterrupt):
        play([interrupted(Site(http, now=clock, log=lambda text: None))], clock=clock, sleep=clock.sleep)
    assert http.sent["pull/status"][-1]["status"] == 0


def test_skipped_devices_send_nothing():
    sent, can = simulate(durability(30), skip=("can_parse", "pylon"))
    assert "load_toad" not in sent and "pylon" not in sent and "engine/data" in sent
    assert can.sled


def test_recorded_pull_ends_at_its_own_distance():
    samples = [(100 + i / 10, i * 0.5, 5.0, 1000.0) for i in range(100)]
    sent, _ = simulate(lambda s: PullRun(s, RecordedPull(samples), "ABC123"))
    assert sent["pull/data"][-1]["distance"] == 49.5
    assert 0.5 in [r["speed"] for r in sent["pull/data"]]


# --- Outputs ----------------------------------------------------------------

@pytest.fixture
def server():
    """An ingest stand-in. `answers` holds status codes to give before 200."""
    class Handler(BaseHTTPRequestHandler):
        seen, answers = [], []

        def do_GET(self):
            self.reply(200)

        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            self.seen.append((self.path, self.headers.get("X-Ingest-Key"), body))
            self.reply(self.answers.pop(0) if self.answers else 200)

        def reply(self, status):
            self.send_response(status)
            if status == 302:
                self.send_header("Location", "/elsewhere")
            self.send_header("Content-Length", "11")
            self.end_headers()
            self.wfile.write(b'{"ok":true}')

        def log_message(self, *args):
            pass

    httpd = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    Handler.url = f"http://127.0.0.1:{httpd.server_port}"
    yield Handler
    httpd.shutdown()
    httpd.server_close()


def post(server, path="/api/ingest/pull/data", device="can_parse"):
    sink = HttpSink(server.url)
    sink.send(Message(device, path, lambda: {"a": 1}))
    return sink, sink.close()


def test_each_device_can_have_its_own_key(server, monkeypatch):
    monkeypatch.setenv("IQS_INGEST_KEY", "shared")
    monkeypatch.setenv("IQS_INGEST_KEY_PYLON_1", "own")
    post(server, device="pylon_1")
    post(server, device="pylon_2")
    assert [key for _, key, _ in server.seen] == ["own", "shared"]


def test_server_errors_are_retried_and_refusals_are_not(server):
    server.answers[:] = [503]
    assert post(server)[1] and len(server.seen) == 2
    server.answers[:] = [401]
    sink, ok = post(server)
    assert not ok and len(server.seen) == 3
    assert dict(sink.failed) == {("/api/ingest/pull/data", "HTTP 401"): 1}


def test_redirects_are_not_followed(server):
    server.answers[:] = [302]
    assert not post(server)[1]
    assert len(server.seen) == 1


def test_only_an_agreed_but_unbuilt_address_may_be_missing(server):
    server.answers[:] = [404]
    sink, ok = post(server, "/api/ingest/pylon")
    assert ok and sink.missing == {"/api/ingest/pylon"}
    server.answers[:] = [404]
    assert not post(server)[1]


def test_real_can_and_the_real_site_need_permission():
    assert is_production("https://ingest.iqsconnect.org/x")
    assert not is_production("http://127.0.0.1:9003")
    assert is_virtual_can("udp_multicast", "239.0.0.1")
    assert not is_virtual_can("socketcan", "no_such_bus0")
    assert not is_virtual_can("slcan", "/dev/ttyUSB0")
    with pytest.raises(SystemExit):
        cli.main(["pull", "--url", "https://ingest.iqsconnect.org"])
    assert cli.main(["pull", "--no-http", "--can", "socketcan", "--sled-channel", "no_such_bus0"]) == 2


def test_engine_answers_a_serial_request_only_while_connected():
    can = pytest.importorskip("can")
    sink = CanSink("virtual", "test_sled", "test_engine")
    reader = can.Bus(interface="virtual", channel="test_engine")
    request = can.Message(arbitration_id=0xEAFF00, data=[0xEC, 0xFE, 0x00], is_extended_id=True)
    try:
        reader.send(request)
        assert reader.recv(0.4) is None
        sink.serial = "ABC123"
        reader.send(request)
        frames = [reader.recv(1) for _ in range(4)]
        assert [(f.arbitration_id, bytes(f.data)) for f in frames] == m.vin_frames("ABC123")
    finally:
        sink.close()
        reader.shutdown()


def test_sled_and_engine_can_share_one_adapter():
    listener = can.Bus(interface="virtual", channel="test_shared", preserve_timestamps=True)
    sink = CanSink("virtual", "test_shared", "test_shared")
    try:
        sink.send_sled(m.sled_frame(1, 2, 3, "pulling"))
        sink.send_engine(m.eec1_frame({"eng_speed": 1500, "eng_percent_torque": 20}))
        assert [listener.recv(1).arbitration_id for _ in range(2)] == [m.SLED_ID, m.EEC1_ID]
        sink.serial = "ABC123"
        listener.send(can.Message(arbitration_id=0x00EAFF00, data=b"\xec\xfe\x00", is_extended_id=True))
        assert listener.recv(1).arbitration_id == m.vin_frames("ABC123")[0][0]
    finally:
        assert sink.close()
        listener.shutdown()


def test_each_team_plays_with_its_own_engine(monkeypatch, capsys):
    played = []
    monkeypatch.setattr("iqs_sim.cli.play", lambda runs: played.extend(
        (run._engine._report.serial, run.model.reset_s) for run in runs))
    monkeypatch.setattr("iqs_sim.cli.time.sleep", lambda s: played.append(s))
    assert cli.main(["pull", "--teams", "2", "--hookup", "15", "--between", "7", "--dry-run"]) == 0
    assert played == [("SIMULATOR00000001", 15), 7, ("SIMULATOR00000002", 15)]
    for wrong in (["--serial", "A"], ["--pull-id", "4"]):
        with pytest.raises(SystemExit):
            cli.main(["pull", "--teams", "2", "--dry-run", *wrong])


def test_saved_readings_are_turned_into_samples():
    from iqs_sim.recorded import load_pull

    class Db:
        def cursor(self, dictionary):
            return self

        def execute(self, sql, values=()):
            assert values == (12,)

        def fetchall(self):
            return [{"pull_time": 0.1, "distance": 1.5, "speed": 0.9, "chain_force": 800}]

    assert load_pull(Db(), "12") == [(0.1, 1.5, 9.0, 800.0)]
