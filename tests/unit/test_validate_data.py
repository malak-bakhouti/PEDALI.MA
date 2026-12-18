"""validate_data.reference() : reference Python pur utilisee pour valider les resultats Spark."""
import json

import validate_data


def ev(trip, status, city="Casablanca", vtype="BIKE", station="S-CAS-001", duration=None, price=None):
    return {"trip_id": trip, "status": status, "city": city, "vehicle_type": vtype, "start_station": station,
            "duration_s": duration, "price_mad": price}


def write(tmp_path, events, stations):
    trips = tmp_path / "trips.jsonl"
    trips.write_text("".join(json.dumps(e) + "\n" for e in events), encoding="utf8")
    st = tmp_path / "stations.json"
    st.write_text(json.dumps([{"station_id": s} for s in stations]), encoding="utf8")
    return trips, st


def test_reference_dedups_and_aggregates(tmp_path):
    events = [
        ev("T1", "RESERVED"),
        ev("T1", "ENDED", duration=600, price=8.0),
        ev("T1", "ENDED", duration=600, price=8.0),                        # doublon (meme trip_id et statut)
        ev("T2", "ENDED", duration=1200, price=12.0),
        ev("T3", "ENDED", city="Rabat", vtype="EBIKE", station="S-RAB-001", duration=300, price=5.0),
        ev("T4", "ENDED", station="S-XXX-999", duration=100, price=1.0),   # station inconnue
    ]
    trips, st = write(tmp_path, events, ["S-CAS-001", "S-RAB-001"])
    ref = validate_data.reference(trips, st)
    assert ref["evenements"] == 6
    assert ref["doublons"] == 1
    assert ref["trajets_termines"] == 4
    assert ref["inconnues"] == 1
    assert ref["chiffre_affaires_par_ville"] == {"Casablanca": 21.0, "Rabat": 5.0}
    assert ref["duree_moyenne_s_par_ville_type"]["Casablanca/BIKE"] == 633.3
    assert ref["top5_stations_depart"][0] == ("S-CAS-001", 2)


def test_reference_on_repository_stations(tmp_path):
    trips, _ = write(tmp_path, [], [])
    ref = validate_data.reference(trips, validate_data.D / "stations.json")
    assert ref["stations"] == 400
    assert ref["evenements"] == 0
