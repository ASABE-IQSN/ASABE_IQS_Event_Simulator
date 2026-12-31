"""Command line for the simulator."""
from __future__ import annotations

import argparse
import itertools
import random
import sys
import time
from typing import Any, Callable, List, Optional

import requests

from .messages import check_serial
from .models import Durability, Pull, RecordedPull
from .outputs import (DEFAULT_CHANNELS, CanSink, HttpSink, NullSink, PrintSink, is_production,
                      is_virtual_can)
from .site import DurabilityRun, ManeuverabilityRun, PullRun, PullRunWithoutState, Site, play

DEVICES = ("can_parse", "engine_decode", "man_dongle", "pylon", "lap_counter", "performance_manager")


def positive(text: str) -> float:
    value = float(text)
    if not 0 < value < float("inf"):
        raise argparse.ArgumentTypeError("must be more than 0")
    return value


def positive_int(text: str) -> int:
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError("must be 1 or more")
    return value


def seconds(text: str) -> float:
    value = float(text)
    if not 0 <= value < float("inf"):
        raise argparse.ArgumentTypeError("must be 0 or more")
    return value


def serial(text: str) -> str:
    try:
        return check_serial(text)
    except ValueError as error:
        raise argparse.ArgumentTypeError(str(error))


def pull_id(text: str) -> str:
    if text != "random" and not text.isdigit():
        raise argparse.ArgumentTypeError('must be a pull ID or "random"')
    return text


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="sim.py", description="Simulates IQS runs with no hardware.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter)
    p.add_argument("run", choices=["all", "pull", "durability", "maneuverability"],
                   help="all: a pull, then durability and maneuverability side by side")
    p.add_argument("--repeat", type=int, default=1, help="times to play it, 0 to keep going")
    p.add_argument("--quick", action="store_true",
                   help="1-minute durability clock and a 15-second maneuverability run")
    p.add_argument("--seed", type=int, default=None, help="get the same runs every time")
    p.add_argument("--serial", type=serial, default="SIMULATOR00000001", help="engine serial to report")
    p.add_argument("--teams", type=positive_int, default=1,
                   help="play it once for each team, with engines SIMULATOR00000001, SIMULATOR00000002 "
                        "and so on, as the website's test event has them")
    p.add_argument("--between", type=seconds, default=10.0,
                   help="seconds with no tractor connected before the next run")

    g = p.add_argument_group("where to send")
    g.add_argument("--url", default="http://127.0.0.1:9003", help="ingest service to post to")
    g.add_argument("--allow-production", action="store_true",
                   help="allow the real site. Simulated runs will show on its live pages")
    g.add_argument("--no-http", action="store_true", help="don't post anything")
    g.add_argument("--dry-run", action="store_true", help="print messages instead of posting them")
    g.add_argument("--skip", nargs="+", choices=DEVICES, default=[], metavar="DEVICE",
                   help="don't post for these, because the real program is running: " + ", ".join(DEVICES))
    g.add_argument("--can", metavar="INTERFACE", default=None,
                   help="also send CAN frames: socketcan, udp_multicast, or another python-can interface")
    g.add_argument("--sled-channel", default=None, help="bus for the sled and load toad (can0)")
    g.add_argument("--engine-channel", default=None, help="bus for the engine (can1)")
    g.add_argument("--allow-real-can", action="store_true", help="allow a CAN bus that isn't virtual")
    g.add_argument("--rate", type=positive, default=10.0, help="readings a second")

    g = p.add_argument_group("pull")
    g.add_argument("--distance", type=positive, default=None, help="feet. Random if left out")
    g.add_argument("--hookup", type=seconds, default=Pull.RESET_S,
                   help="seconds from the tractor connecting until the sled pulls")
    g.add_argument("--no-sled-state", action="store_true", help="a sled that doesn't report its state")
    g.add_argument("--pause", action="store_true", help="stop moving for 4 seconds halfway")
    g.add_argument("--from-db", type=pull_id, metavar="PULL_ID", default=None,
                   help='play back a saved pull, or "random". Needs a database copy')
    g.add_argument("--pull-id", type=int, default=None, help="also send today's live status for this pull")

    g = p.add_argument_group("durability")
    g.add_argument("--clock", type=positive, default=1200.0, help="clock length in seconds")
    g.add_argument("--engine-off", action="store_true", help="switch the engine off for 10 seconds")
    g.add_argument("--engine-lost", action="store_true",
                   help="lose the engine connection for 10 seconds, still driving")
    g.add_argument("--durability-id", type=int, default=None, help="also send today's live status for this run")

    g = p.add_argument_group("maneuverability")
    g.add_argument("--duration", type=positive, default=60.0, help="length in seconds")
    g.add_argument("--maneuverability-id", type=int, default=None,
                   help="also send today's live status for this run")
    return p


def open_can(args: argparse.Namespace) -> CanSink:
    sled, engine = DEFAULT_CHANNELS.get(args.can, ("can0", "can1"))
    sled, engine = args.sled_channel or sled, args.engine_channel or engine
    real = [c for c in (sled, engine) if not is_virtual_can(args.can, c)]
    if real and not args.allow_real_can:
        raise ValueError(f"{args.can} {', '.join(real)} is missing or isn't a virtual bus. "
                         "See the README to make one, or add --allow-real-can")
    return CanSink(args.can, sled, engine)


def run_sets(args: argparse.Namespace, site: Site, rng: random.Random, serial: str) -> List[Callable[[], List[Any]]]:
    """What to play: each entry makes the runs that go side by side."""
    clock = 60.0 if args.quick else args.clock
    duration = 15.0 if args.quick else args.duration
    samples = None
    if args.from_db and args.run in ("all", "pull"):
        from .recorded import connect, load_pull
        db = connect()
        try:
            samples = load_pull(db, args.from_db)
        finally:
            db.close()
        RecordedPull(samples)  # complain about an empty pull before starting

    def pull() -> PullRun:
        model = RecordedPull(samples) if samples else Pull(
            args.distance or rng.uniform(120, 260), rng, pause=args.pause)
        model.reset_s = args.hookup
        kind = PullRunWithoutState if args.no_sled_state else PullRun
        return kind(site, model, serial, args.pull_id)

    def durability() -> DurabilityRun:
        model = Durability(clock, rng, engine_off=args.engine_off, engine_lost=args.engine_lost)
        return DurabilityRun(site, model, serial, args.durability_id)

    def maneuverability() -> ManeuverabilityRun:
        return ManeuverabilityRun(site, duration, serial, args.maneuverability_id)

    return {
        "pull": [lambda: [pull()]],
        "durability": [lambda: [durability()]],
        "maneuverability": [lambda: [maneuverability()]],
        "all": [lambda: [pull()], lambda: [durability(), maneuverability()]],
    }[args.run]


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.repeat < 0:
        parser.error("--repeat can't be negative")
    if args.teams > 1 and args.serial != parser.get_default("serial"):
        parser.error("use --serial or --teams, not both")
    if args.teams > 1 and (args.pull_id or args.durability_id or args.maneuverability_id):
        parser.error("a run ID is for one team, so leave out --teams")
    if args.no_http and args.dry_run:
        parser.error("use --no-http or --dry-run, not both")
    if args.no_http and not args.can:
        parser.error("--no-http needs --can, or nothing would be sent")

    http: Any
    if args.no_http:
        http = NullSink()
    elif args.dry_run:
        http = PrintSink()
    else:
        if not args.url.startswith(("http://", "https://")):
            parser.error("--url has to start with http:// or https://")
        if is_production(args.url) and not args.allow_production:
            parser.error("that is the real site, and simulated runs would show on its live pages. "
                         "Add --allow-production if you mean it")
        http = HttpSink(args.url)
        try:
            http.check()
        except requests.RequestException as error:
            print(f"Can't reach {args.url}: {type(error).__name__}", file=sys.stderr)
            return 2

    can = None
    try:
        can = open_can(args) if args.can else None
        site = Site(http, can, tuple(args.skip), args.rate)
        rng = random.Random(args.seed)
        serials = [args.serial] if args.teams == 1 else [f"SIMULATOR{n:08d}" for n in range(1, args.teams + 1)]
        sets = [make for each in serials for make in run_sets(args, site, rng, each)]
    except Exception as error:  # missing interface, driver, database or saved pull
        if can:
            can.close()
        print(f"Can't start: {error}", file=sys.stderr)
        return 2

    stopped = False
    first = True
    try:
        for _ in range(args.repeat) if args.repeat else itertools.count():
            for make in sets:
                if not first:
                    time.sleep(args.between)
                first = False
                play(make())
    except KeyboardInterrupt:
        stopped = True
        print("\nStopping")
    # Close both, so each prints its summary.
    results = [sink.close() for sink in (http, can) if sink]
    return 130 if stopped else 0 if all(results) else 1
