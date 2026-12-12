import re

import pytest

from travel_lakehouse.dataform_local import (
    DUCKDB_HELPERS,
    Action,
    SqlxError,
    builtin_assertions,
    compile_sql,
    parse_sqlx,
)

SQLX = """
config {
  type: "incremental",
  schema: "travel_silver",
  uniqueKey: ["id"],
  description: "teste, com virgula",
  bigqueryOptions: { partitionBy: "DATE(ts)", },
  assertions: { uniqueKey: ["id"], nonNull: ["id", "v"], rowConditions: ["v > 0"] },
}

SELECT id, SAFE_CAST(v AS NUMERIC) AS v, ${helpers.daysBetween("a", "b")} AS d
FROM ${ref("bronze_x")}
${when(incremental(), `WHERE ts > (SELECT MAX(ts) FROM ${self()})`, `WHERE TRUE`)}
"""


def _action():
    config, body = parse_sqlx(SQLX)
    return Action(name="silver_x", type=config["type"], schema=config["schema"], config=config,
                  body=body, refs=["bronze_x"])


def test_parse_config_block():
    config, body = parse_sqlx(SQLX)
    assert config["type"] == "incremental"
    assert config["uniqueKey"] == ["id"]
    assert config["bigqueryOptions"]["partitionBy"] == "DATE(ts)"
    assert body.startswith("SELECT")


def test_compile_full_and_incremental():
    targets = {"bronze_x": "travel_bronze.bronze_x"}
    full = compile_sql(_action(), targets, incremental=False)
    inc = compile_sql(_action(), targets, incremental=True)
    assert "travel_bronze.bronze_x" in full and "WHERE TRUE" in full
    assert "MAX(ts) FROM travel_silver.silver_x" in inc
    assert "TRY_CAST(v AS DECIMAL(18, 2))" in full
    assert "date_diff('day', a, b)" in full
    assert "${" not in full + inc


def test_unknown_ref_raises():
    with pytest.raises(SqlxError):
        compile_sql(_action(), targets={})


def test_builtin_assertions_generated():
    names = {a.name for a in builtin_assertions(_action())}
    assert names == {
        "silver_x_assertions_uniqueKey_0",
        "silver_x_assertions_rowConditions_nonNull",
        "silver_x_assertions_rowConditions",
    }


def test_helpers_js_matches_local_equivalents(project):
    from conftest import DATAFORM_DIR

    js = (DATAFORM_DIR / "includes" / "helpers.js").read_text(encoding="utf-8")
    exported = re.search(r"module\.exports\s*=\s*\{([^}]*)\}", js).group(1)
    assert {n.strip() for n in exported.split(",") if n.strip()} == set(DUCKDB_HELPERS)


def test_project_has_all_layers(project):
    schemas = {a.schema for a in project.actions.values()}
    assert {"travel_bronze", "travel_silver", "travel_gold", "travel_assertions"} <= schemas
    # todas as acoes compilam sem expressoes JS remanescentes
    for action in project.actions.values():
        assert "${" not in compile_sql(action, project.targets())
