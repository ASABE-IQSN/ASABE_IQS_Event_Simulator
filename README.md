# ASABE IQS Event Simulator

Simulates a pull, a durability run and a maneuverability run, so the rest of the system can be tested without a sled, a tractor or a database. It sends the messages that the on-site programs send, over HTTPS and, if you want, as CAN frames.

```bash
pip install -r requirements.txt
python sim.py all          # a pull, then durability and maneuverability side by side
python sim.py all --quick  # the same, with a 1-minute durability clock
```

It posts to an ingest service on this computer, `http://127.0.0.1:9003`. Use `--url` for another one. When it finishes, it prints what the server accepted and refused, and exits with 1 if anything failed.

To see the messages without a server, add `--dry-run`.

## What each run does

| Run | What happens |
|---|---|
| `pull` | The sled is `resetting`, `pulling`, then `stopped`. It reports `stopped` about a second before it is still |
| `durability` | The tractor laps a 100 m course past four pylons, starting at pylon 1. The clock starts at the first pass and the run ends when it reaches zero |
| `maneuverability` | The dongle reports the engine serial. An operator starts and stops these runs, so nothing else is sent |

| Option | What it tests |
|---|---|
| `--no-sled-state` | A sled that hasn't been updated and reports no state |
| `--pause` | The sled stops moving halfway, while still `pulling` |
| `--engine-off` | The engine is switched off for 10 seconds, and reports 0 rpm |
| `--engine-lost` | The engine connection drops for 10 seconds, with the tractor still driving |
| `--serial ABC123` | A particular engine, such as the wrong team's |
| `--seed 1` | The same run every time |
| `--repeat 0` | Keeps going until you press Ctrl+C |

`python sim.py --help` lists the rest.

## Live pages

Devices don't send run IDs. Today's live pages also need to be told which run is live, so give the ID of a run in the server's database:

```bash
python sim.py pull --pull-id 1204
```

`--durability-id` and `--maneuverability-id` do the same. These send the status messages that `performance_manager` sends today.

## Device keys

Set `IQS_INGEST_KEY` to use one key for every device. To give a device its own, add its name: `IQS_INGEST_KEY_CAN_PARSE`, `IQS_INGEST_KEY_ENGINE_DECODE`, `IQS_INGEST_KEY_MAN_DONGLE`, `IQS_INGEST_KEY_PYLON_1` and so on.

## CAN frames

This sends the same readings as CAN frames, for testing `can_parse` and `engine_decode`. The sled and load toad go on `can0` and the engine on `can1`. On Linux, make two virtual buses first:

```bash
sudo modprobe vcan
for bus in can0 can1; do sudo ip link add dev $bus type vcan; sudo ip link set $bus up; done
python sim.py pull --can socketcan --skip can_parse engine_decode
```

`--skip` stops the simulator posting for the programs you are testing, so readings don't arrive twice. The engine gives its serial only when asked, as a real one does.

Without Linux, `--can udp_multicast` sends the frames to other python-can programs: the sled and load toad on `239.74.163.2` port 43113, and the engine on `239.74.163.3` port 43114. The simulator refuses a bus that isn't virtual unless you add `--allow-real-can`, because its frames would mix with real ones.

## Playing back a real pull

`--from-db 1204` or `--from-db random` plays a saved pull from a copy of the event database. Install `requirements-db.txt`, and put `DB_IP`, `DB_UNAME`, `DB_PWORD` and `DB_NAME` in `resources/secrets/local_secrets.py`.

## Tests

```bash
pip install pytest
python -m pytest
```
