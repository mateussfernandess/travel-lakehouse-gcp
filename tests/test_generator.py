import csv

from travel_lakehouse.generator import ENTITIES, POLICIES, generate_batch, write_batch


def test_generation_is_deterministic():
    assert generate_batch(1, 50).tables == generate_batch(1, 50).tables
    assert generate_batch(1, 50, seed=1).tables != generate_batch(1, 50, seed=2).tables


def test_all_entities_present_and_ids_reference_dimensions():
    batch = generate_batch(1, 80)
    assert set(batch.tables) == set(ENTITIES)
    employees = {e["employee_id"] for e in batch.tables["employees"]}
    cost_centers = {c["cost_center_id"] for c in batch.tables["cost_centers"]}
    trips = {t["trip_id"] for t in batch.tables["trips"]}
    assert {e["cost_center_id"] for e in batch.tables["employees"]} <= cost_centers
    assert {t["employee_id"] for t in batch.tables["trips"]} <= employees
    for entity in ("flight_bookings", "hotel_bookings", "expenses"):
        assert {r["trip_id"] for r in batch.tables[entity]} <= trips
    assert {p["job_level"] for p in batch.tables["travel_policies"]} == set(POLICIES)


def test_dirty_data_is_injected():
    expenses = generate_batch(1, 300).tables["expenses"]
    ids = [e["expense_id"] for e in expenses]
    assert len(ids) > len(set(ids)), "deveria haver reenvios duplicados"
    assert any(e["amount"] == "" for e in expenses)
    assert any(e["amount"].startswith("-") for e in expenses)
    assert any(e["category"] != e["category"].strip().upper() for e in expenses)


def test_later_batch_has_new_ids_and_corrections():
    b1, b2 = generate_batch(1, 100), generate_batch(2, 100)
    assert b2.extracted_at > b1.extracted_at
    b1_trips = {t["trip_id"] for t in b1.tables["trips"]}
    assert not b1_trips & {t["trip_id"] for t in b2.tables["trips"]}
    corrected = {e["expense_id"] for e in b2.tables["expenses"]} & {e["expense_id"] for e in b1.tables["expenses"]}
    assert corrected, "lote 2 deveria reenviar despesas corrigidas do lote 1"


def test_write_batch_layout(tmp_path):
    paths = write_batch(generate_batch(3, 20), tmp_path)
    assert len(paths) == len(ENTITIES)
    for entity in ENTITIES:
        file = tmp_path / entity / "batch=0003" / f"{entity}.csv"
        assert file.exists()
        with file.open(encoding="utf-8") as fh:
            assert "extracted_at" in next(csv.reader(fh))


def test_write_batch_parquet(tmp_path):
    paths = write_batch(generate_batch(1, 10), tmp_path, fmt="parquet")
    assert all(p.suffix == ".parquet" and p.exists() for p in paths)
