"""Le generateur d'evenements respecte le format du sujet et reste deterministe."""
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import pytest

import producer as prod

STATIONS = Path(__file__).resolve().parents[2] / "data" / "stations.json"
START = datetime(2026, 10, 17, tzinfo=timezone.utc)
STATUSES = {"RESERVED", "UNLOCKED", "ENDED", "CANCELLED", "FAULT_REPORTED"}
FIELDS = {"trip_id", "user_id", "vehicle_id", "vehicle_type", "start_station", "end_station", "city", "status",
          "duration_s", "distance_km", "battery_pct", "price_mad", "event_time"}


def make(seed=42):
    return prod.Generator(STATIONS, seed, START, 30)


@pytest.fixture(scope="module")
def history():
    return make().history(3000)


def test_history_is_deterministic():
    assert make(7).history(500) == make(7).history(500)
    assert make(7).history(500) != make(8).history(500)


def test_history_size_and_fields(history):
    assert len(history) == 3000
    for e in history:
        assert set(e) == FIELDS
        assert e["status"] in STATUSES
        datetime.strptime(e["event_time"], prod.FMT)


def test_ended_only_fields(history):
    for e in history:
        ended = e["status"] == "ENDED"
        assert (e["end_station"] is not None) == ended
        assert (e["duration_s"] is not None) == ended
        assert (e["price_mad"] is not None) == ended
        assert (e["distance_km"] is not None) == ended


def test_battery_is_null_only_for_classic_bikes(history):
    for e in history:
        assert (e["battery_pct"] is None) == (e["vehicle_type"] == "BIKE")


def test_history_contains_duplicates_to_clean(history):
    keys = Counter((e["trip_id"], e["status"]) for e in history)
    assert any(n > 1 for n in keys.values())


def test_trip_state_machine():
    gen = make()
    for _ in range(300):
        statuses = [e["status"] for e in gen.trip()]
        assert statuses in (["RESERVED", "CANCELLED"], ["RESERVED", "UNLOCKED", "ENDED"],
                            ["RESERVED", "UNLOCKED", "FAULT_REPORTED"])


def test_injected_faulty_vehicle():
    events = make().trip(force_fault=True)
    assert {e["vehicle_id"] for e in events} == {prod.FAULTY_VEHICLE[0]}
    assert events[-1]["status"] == "FAULT_REPORTED"


def test_price_follows_duration():
    gen = make()
    ended = [e for _ in range(200) for e in gen.trip() if e["status"] == "ENDED"]
    assert ended
    for e in ended:
        expected = round(3 + e["duration_s"] / 60 * prod.PRICE_PER_MIN[e["vehicle_type"]], 2)
        assert e["price_mad"] == expected
