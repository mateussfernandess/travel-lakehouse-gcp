"""Valida a logica SQL das camadas executando o projeto Dataform no DuckDB."""

from travel_lakehouse.dataform_local import connect, register_landing, run_project
from travel_lakehouse.generator import generate_batch, write_batch


def scalar(con, sql):
    return con.execute(sql).fetchone()[0]


def test_all_assertions_pass(lakehouse):
    _, result = lakehouse
    assert len(result.assertions) >= 30
    assert result.failed_assertions == {}


def test_bronze_keeps_raw_rows(lakehouse):
    con, _ = lakehouse
    assert scalar(con, "SELECT COUNT(*) FROM travel_bronze.bronze_expenses") == scalar(
        con, "SELECT COUNT(*) FROM travel_raw.raw_expenses")


def test_silver_removes_duplicates_and_invalid_rows(lakehouse):
    con, _ = lakehouse
    raw_ids = scalar(con, "SELECT COUNT(DISTINCT expense_id) FROM travel_raw.raw_expenses")
    raw_rows = scalar(con, "SELECT COUNT(*) FROM travel_raw.raw_expenses")
    silver = scalar(con, "SELECT COUNT(*) FROM travel_silver.silver_expenses")
    assert raw_rows > raw_ids > silver  # duplicatas e valores invalidos removidos
    assert scalar(con, "SELECT COUNT(*) FROM travel_silver.silver_expenses WHERE category <> UPPER(TRIM(category))") == 0
    assert scalar(con, "SELECT COUNT(*) FROM travel_silver.silver_trips WHERE end_date < start_date") == 0


def test_currency_conversion(lakehouse):
    con, _ = lakehouse
    rows = con.execute("""
        SELECT DISTINCT currency, ROUND(amount_brl / amount, 1)
        FROM travel_silver.silver_expenses WHERE amount >= 10 ORDER BY 1""").fetchall()
    rates = {cur: float(r) for cur, r in rows}
    assert rates["BRL"] == 1.0
    assert rates.get("USD", 5.4) == 5.4


def test_trip_cost_matches_components(lakehouse):
    con, _ = lakehouse
    approved = scalar(con, "SELECT COUNT(*) FROM travel_silver.silver_trips WHERE status = 'APPROVED'")
    assert scalar(con, "SELECT COUNT(*) FROM travel_gold.fct_trip_cost") == approved
    flights = scalar(con, "SELECT SUM(fare_brl) FROM travel_silver.silver_flight_bookings")
    assert scalar(con, "SELECT SUM(flight_cost_brl) FROM travel_gold.fct_trip_cost") == flights


def test_policy_violations_follow_policy(lakehouse):
    con, _ = lakehouse
    # recomputa uma regra independentemente e compara com a gold
    expected = scalar(con, """
        SELECT COUNT(*)
        FROM travel_silver.silver_hotel_bookings h
        JOIN travel_silver.silver_trips t USING (trip_id)
        JOIN travel_silver.silver_employees e USING (employee_id)
        JOIN travel_silver.silver_travel_policies p USING (job_level)
        WHERE t.status = 'APPROVED' AND h.nightly_rate_brl > p.max_hotel_nightly_brl""")
    got = scalar(con, "SELECT COUNT(*) FROM travel_gold.fct_policy_violations WHERE violation_type = 'HOTEL_RATE_ABOVE_LIMIT'")
    assert got == expected > 0


def test_marts_aggregate_fact(lakehouse):
    con, _ = lakehouse
    assert scalar(con, "SELECT SUM(total_cost_brl) FROM travel_gold.mart_cost_center_monthly") == scalar(
        con, "SELECT SUM(total_cost_brl) FROM travel_gold.fct_trip_cost")
    assert scalar(con, "SELECT SUM(trips) FROM travel_gold.mart_policy_compliance") == scalar(
        con, "SELECT COUNT(*) FROM travel_gold.fct_trip_cost")


def test_incremental_run_merges_new_batch(project, tmp_path):
    write_batch(generate_batch(1, 120), tmp_path)
    con = connect()
    register_landing(con, tmp_path)
    run_project(con, project, full_refresh=True)
    bronze_before = scalar(con, "SELECT COUNT(*) FROM travel_bronze.bronze_expenses")
    trips_before = scalar(con, "SELECT COUNT(*) FROM travel_silver.silver_trips")

    batch2 = generate_batch(2, 120)
    write_batch(batch2, tmp_path)
    result = run_project(con, project)  # incremental
    assert result.failed_assertions == {}

    # bronze: append somente do novo lote
    new_rows = len(batch2.tables["expenses"])
    assert scalar(con, "SELECT COUNT(*) FROM travel_bronze.bronze_expenses") == bronze_before + new_rows
    # silver: novas viagens adicionadas, sem chaves duplicadas
    assert scalar(con, "SELECT COUNT(*) FROM travel_silver.silver_trips") > trips_before
    # despesas corrigidas no lote 2 substituem a versao do lote 1 (MERGE por expense_id)
    stale = scalar(con, """
        SELECT COUNT(*) FROM travel_silver.silver_expenses s
        JOIN (SELECT UPPER(TRIM(expense_id)) AS expense_id, MAX(_extracted_at) AS last_seen
              FROM travel_bronze.bronze_expenses
              WHERE TRY_CAST(amount AS DECIMAL(18, 2)) > 0
              GROUP BY 1) b USING (expense_id)
        WHERE s._extracted_at <> b.last_seen""")
    assert stale == 0
    assert scalar(con, "SELECT COUNT(*) FROM travel_silver.silver_expenses WHERE _extracted_at = TIMESTAMP '2026-01-31 03:00:00'") > 0

    # rodar de novo sem novos arquivos nao altera nada (idempotente)
    before = dict(result.tables)
    assert run_project(con, project).tables == before
