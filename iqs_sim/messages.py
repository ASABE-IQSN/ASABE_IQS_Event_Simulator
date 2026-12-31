"""CAN frames and the values on-site programs read back out of them.

The formats come from docs/spec/interfaces.md in the mega repo. No I/O here.
"""
from __future__ import annotations

import struct
from typing import Dict, List, Optional, Tuple

Frame = Tuple[int, bytes]  # 29-bit ID, data

# --- Sled and load toad (can0) ---------------------------------------------

SLED_ID = 0x00000000
LOAD_TOAD_ID = 0x1CFF0103
SLED_STATES = {"unknown": 0, "resetting": 1, "pulling": 2, "stopped": 3}
_STATE_NAMES = {number: name for name, number in SLED_STATES.items()}


def _u16(value: float) -> int:
    return max(0, min(0xFFFF, round(value)))


def _u8(value: float) -> int:
    return max(0, min(0xFF, round(value)))


def sled_frame(distance_ft: float, speed_fps: float, force_lbf: float, state: str) -> Frame:
    # The sled puts whole ft/s in the speed bytes. Sled_DBC.dbc scales them by
    # 0.1, which is why the decoded speed reads 10 times too low.
    return SLED_ID, struct.pack(
        "<HHHBB", _u16(distance_ft / 0.01), _u16(speed_fps), _u16(force_lbf / 0.1),
        SLED_STATES[state], 0)


def read_sled(data: bytes) -> Dict[str, object]:
    """What can_parse posts for a sled frame: the right speed, and the 10x low one
    that the website still corrects for the older programs."""
    distance, speed, force, state, _ = struct.unpack("<HHHBB", data)
    return {
        "distance": round(distance * 0.01, 2),
        "speed_mph": round(speed * 3600 / 5280, 2),
        "speed": round(speed * 0.1, 1),
        "force": round(force * 0.1, 1),
        "sled_state": _STATE_NAMES.get(state, "unknown"),
    }


def load_toad_frame(pressure: float, pump_rpm: float, wheel_mph: float, tank_temp: int = 50) -> Frame:
    return LOAD_TOAD_ID, struct.pack(
        "<HHHh", _u16(pressure), _u16(pump_rpm), _u16(wheel_mph / 0.1), tank_temp)


def read_load_toad(data: bytes) -> Dict[str, float]:
    pressure, _, speed, _ = struct.unpack("<HHHh", data)
    return {"drive_pressure": float(pressure), "speed": round(speed * 0.1, 1)}


# --- Engine, J1939 (can1) --------------------------------------------------

EEC1_ID = 0x0CF00400
EEC2_ID = 0x0CF00300
ET1_ID = 0x18FEEE00
EFL_P1_ID = 0x18FEEF00
LFE_ID = 0x18FEF200
IC1_ID = 0x18FEF600
DD_ID = 0x18FEFC00

VIN_PGN = 0xFEEC  # carries SPN 237, the engine serial
VIN_LENGTH = 18   # the decoders ignore anything shorter

ENGINE_FIELDS = (
    "eng_speed", "eng_percent_torque", "percent_load", "throttle_pos", "fuel_level",
    "coolant_temp", "oil_temp", "oil_press", "turbo_boost_press", "fuel_rate",
)


def _j1939(**at: int) -> bytes:
    """Eight bytes of 0xFF ("not available") with some filled in, as b2=0x10."""
    data = bytearray(b"\xff" * 8)
    for name, value in at.items():
        data[int(name[1:])] = value
    return bytes(data)


def _split(value: int) -> Tuple[int, int]:
    return value & 0xFF, value >> 8


def eec1_frame(v: Dict[str, float]) -> Frame:
    low, high = _split(_u16(v["eng_speed"] / 0.125))
    return EEC1_ID, _j1939(b2=_u8(v["eng_percent_torque"] + 125), b3=low, b4=high)


def slow_engine_frames(v: Dict[str, float]) -> List[Frame]:
    """The engine messages that are sent about once a second."""
    fuel_low, fuel_high = _split(_u16(v["fuel_rate"] / 0.05))
    # Oil temperature follows the engine DBC on the livestream computer (1 °C a
    # bit, from -40). Standard J1939 scales it differently.
    oil_low, oil_high = _split(_u16(v["oil_temp"] + 40))
    return [
        (EEC2_ID, _j1939(b2=_u8(v["percent_load"]))),
        (ET1_ID, _j1939(b0=_u8(v["coolant_temp"] + 40), b2=oil_low, b3=oil_high)),
        (EFL_P1_ID, _j1939(b3=_u8(v["oil_press"] / 4))),
        (LFE_ID, _j1939(b0=fuel_low, b1=fuel_high, b6=_u8(v["throttle_pos"] / 0.4))),
        (IC1_ID, _j1939(b1=_u8(v["turbo_boost_press"] / 2))),
        (DD_ID, _j1939(b1=_u8(v["fuel_level"] / 0.4))),
    ]


def read_engine(frame: Frame) -> Dict[str, float]:
    """The engine values in one frame, as engine_decode would read them."""
    can_id, d = frame
    if can_id == EEC1_ID:
        return {"eng_speed": (d[3] | d[4] << 8) * 0.125, "eng_percent_torque": d[2] - 125.0}
    if can_id == EEC2_ID:
        return {"percent_load": float(d[2])}
    if can_id == ET1_ID:
        return {"coolant_temp": d[0] - 40.0, "oil_temp": (d[2] | d[3] << 8) - 40.0}
    if can_id == EFL_P1_ID:
        return {"oil_press": d[3] * 4.0}
    if can_id == LFE_ID:
        return {"fuel_rate": round((d[0] | d[1] << 8) * 0.05, 2), "throttle_pos": round(d[6] * 0.4, 1)}
    if can_id == IC1_ID:
        return {"turbo_boost_press": d[1] * 2.0}
    if can_id == DD_ID:
        return {"fuel_level": round(d[1] * 0.4, 1)}
    return {}


def requested_pgn(can_id: int, data: bytes) -> Optional[int]:
    """The PGN a J1939 request asks for, or None if this isn't a request."""
    if (can_id >> 16) & 0xFF != 0xEA or len(data) < 3:
        return None
    return data[0] | data[1] << 8 | data[2] << 16


def check_serial(serial: str) -> str:
    if not serial or not serial.isascii() or not serial.isprintable() or len(serial) > VIN_LENGTH:
        raise ValueError(f"an engine serial is 1 to {VIN_LENGTH} plain characters")
    if serial != serial.strip():
        raise ValueError("an engine serial can't start or end with a space")
    return serial


def vin_frames(serial: str) -> List[Frame]:
    """The serial as a J1939 broadcast (BAM), padded with nulls."""
    payload = serial.encode("ascii").ljust(VIN_LENGTH, b"\0")
    chunks = [payload[i:i + 7] for i in range(0, len(payload), 7)]
    header = bytes([0x20, len(payload) & 0xFF, len(payload) >> 8, len(chunks), 0xFF,
                    VIN_PGN & 0xFF, VIN_PGN >> 8, 0])
    return [(0x1CECFF00, header)] + [
        (0x1CEBFF00, bytes([number]) + chunk.ljust(7, b"\xff"))
        for number, chunk in enumerate(chunks, start=1)
    ]
