"""Mini "compilador" de SQLX (Dataform) para executar o pipeline localmente no DuckDB.

O objetivo NAO e reimplementar o Dataform, e sim validar a logica SQL das
camadas bronze/silver/gold sem precisar de um projeto GCP. Suporta o
subconjunto de recursos usado neste repositorio:

* bloco ``config { ... }`` (type, schema, uniqueKey, assertions, ...);
* ``${ref("nome")}``, ``${self()}``;
* ``${when(incremental(), `sql_se_incremental`, `sql_se_full`)}``;
* ``${helpers.funcao("arg", ...)}`` (funcoes de ``includes/helpers.js``);
* assertions embutidas (uniqueKey, nonNull, rowConditions) e acoes ``assertion``;
* traducao minima de dialeto BigQuery -> DuckDB.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from graphlib import TopologicalSorter
from pathlib import Path

import duckdb

RAW_SCHEMA = "travel_raw"
ENTITIES = (
    "cost_centers",
    "employees",
    "travel_policies",
    "trips",
    "flight_bookings",
    "hotel_bookings",
    "expenses",
)

# Equivalentes DuckDB das funcoes de dataform/includes/helpers.js
DUCKDB_HELPERS = {
    "daysBetween": lambda start, end: f"date_diff('day', {start}, {end})",
    "monthStart": lambda col: f"CAST(date_trunc('month', {col}) AS DATE)",
}

DIALECT_RULES = [
    (re.compile(r"\bSAFE_CAST\s*\(", re.I), "TRY_CAST("),
    (re.compile(r"\bFLOAT64\b", re.I), "DOUBLE"),
    (re.compile(r"\bNUMERIC\b", re.I), "DECIMAL(18, 2)"),
    (re.compile(r"\*\s*EXCEPT\s*\(", re.I), "* EXCLUDE ("),
]

REF_RE = re.compile(r"\$\{\s*ref\(\s*\"([^\"]+)\"\s*\)\s*\}")
SELF_RE = re.compile(r"\$\{\s*self\(\s*\)\s*\}")
HELPER_RE = re.compile(r"\$\{\s*helpers\.(\w+)\(([^)]*)\)\s*\}")
WHEN_PREFIX = re.compile(r"\$\{\s*when\(\s*incremental\(\)\s*,\s*")


class SqlxError(ValueError):
    pass


# --------------------------------------------------------------------------- parsing


def _js_object_to_json(src: str) -> str:
    """Converte um objeto literal JS simples (chaves sem aspas, virgula final) em JSON."""
    out, i, n = [], 0, len(src)
    while i < n:
        ch = src[i]
        if ch in "\"'":
            j = i + 1
            while j < n and src[j] != ch:
                j += 2 if src[j] == "\\" else 1
            out.append('"' + src[i + 1 : j].replace('"', '\\"') + '"' if ch == "'" else src[i : j + 1])
            i = j + 1
        elif ch.isalpha() or ch == "_":
            j = i
            while j < n and (src[j].isalnum() or src[j] == "_"):
                j += 1
            word = src[i:j]
            k = j
            while k < n and src[k].isspace():
                k += 1
            out.append(f'"{word}"' if k < n and src[k] == ":" else word)
            i = j
        elif ch == ",":
            k = i + 1
            while k < n and src[k].isspace():
                k += 1
            if k < n and src[k] in "}]":
                i += 1
                continue
            out.append(ch)
            i += 1
        else:
            out.append(ch)
            i += 1
    return "".join(out)


def _matching_brace(text: str, start: int) -> int:
    depth, i, in_str = 0, start, None
    while i < len(text):
        ch = text[i]
        if in_str:
            if ch == "\\":
                i += 1
            elif ch == in_str:
                in_str = None
        elif ch in "\"'`":
            in_str = ch
        elif ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                return i
        i += 1
    raise SqlxError("bloco config sem chave de fechamento")


def parse_sqlx(text: str) -> tuple[dict, str]:
    """Separa o bloco ``config`` (como dict) do corpo SQL."""
    m = re.search(r"\bconfig\s*\{", text)
    if not m:
        raise SqlxError("arquivo SQLX sem bloco config")
    open_idx = text.index("{", m.start())
    close_idx = _matching_brace(text, open_idx)
    config = json.loads(_js_object_to_json(text[open_idx : close_idx + 1]))
    body = (text[: m.start()] + text[close_idx + 1 :]).strip()
    return config, body


@dataclass
class Action:
    name: str
    type: str
    schema: str | None
    config: dict
    body: str
    path: Path | None = None
    refs: list[str] = field(default_factory=list)

    @property
    def target(self) -> str:
        return f"{self.schema}.{self.name}"


def load_action(path: Path, default_schema: str = "travel_lakehouse") -> Action:
    config, body = parse_sqlx(Path(path).read_text(encoding="utf-8"))
    kind = config.get("type", "table")
    schema = config.get("schema", "travel_assertions" if kind == "assertion" else default_schema)
    return Action(
        name=config.get("name", Path(path).stem),
        type=kind,
        schema=schema,
        config=config,
        body=body,
        path=Path(path),
        refs=sorted(set(REF_RE.findall(body))),
    )


def builtin_assertions(action: Action) -> list[Action]:
    """Gera acoes de assertion equivalentes as assertions embutidas do Dataform."""
    spec = action.config.get("assertions") or {}
    ref = f'${{ref("{action.name}")}}'
    out: list[Action] = []
    if spec.get("uniqueKey"):
        keys = ", ".join(spec["uniqueKey"])
        out.append((f"{action.name}_assertions_uniqueKey_0",
                    f"SELECT {keys}, COUNT(*) AS n FROM {ref} GROUP BY {keys} HAVING COUNT(*) > 1"))
    if spec.get("nonNull"):
        cond = " OR ".join(f"{c} IS NULL" for c in spec["nonNull"])
        out.append((f"{action.name}_assertions_rowConditions_nonNull", f"SELECT * FROM {ref} WHERE {cond}"))
    if spec.get("rowConditions"):
        cond = " OR ".join(f"NOT ({c})" for c in spec["rowConditions"])
        out.append((f"{action.name}_assertions_rowConditions", f"SELECT * FROM {ref} WHERE {cond}"))
    return [
        Action(name=n, type="assertion", schema="travel_assertions", config={}, body=sql, refs=[action.name])
        for n, sql in out
    ]


# --------------------------------------------------------------------------- compile


def _split_args(raw: str) -> list[str]:
    return [a.strip().strip("\"'") for a in raw.split(",") if a.strip()]


def _expand_when(sql: str, incremental: bool) -> str:
    while (m := WHEN_PREFIX.search(sql)) is not None:
        i = m.end()
        branches = []
        while sql[i] == "`":
            end = sql.index("`", i + 1)
            branches.append(sql[i + 1 : end])
            i = end + 1
            while sql[i] in " ,\n\t":
                i += 1
        if not sql.startswith(")}", i) or not branches:
            raise SqlxError("sintaxe when(incremental(), ...) nao suportada")
        chosen = branches[0] if incremental else (branches[1] if len(branches) > 1 else "")
        sql = sql[: m.start()] + chosen + sql[i + 2 :]
    return sql


def compile_sql(action: Action, targets: dict[str, str], incremental: bool = False) -> str:
    """Compila o corpo SQLX em SQL DuckDB executavel."""
    sql = _expand_when(action.body, incremental)

    def _ref(m: re.Match) -> str:
        name = m.group(1)
        if name not in targets:
            raise SqlxError(f"{action.name}: ref para acao desconhecida '{name}'")
        return targets[name]

    def _helper(m: re.Match) -> str:
        fn = DUCKDB_HELPERS.get(m.group(1))
        if fn is None:
            raise SqlxError(f"helper sem equivalente DuckDB: {m.group(1)}")
        return fn(*_split_args(m.group(2)))

    sql = REF_RE.sub(_ref, sql)
    sql = SELF_RE.sub(action.target, sql)
    sql = HELPER_RE.sub(_helper, sql)
    if "${" in sql:
        raise SqlxError(f"{action.name}: expressao JS nao suportada: {sql[sql.index('${'):][:60]}")
    for pattern, repl in DIALECT_RULES:
        sql = pattern.sub(repl, sql)
    return sql


# --------------------------------------------------------------------------- project / run


@dataclass
class Project:
    actions: dict[str, Action]

    @classmethod
    def load(cls, dataform_dir: Path) -> "Project":
        actions: dict[str, Action] = {}
        for path in sorted(Path(dataform_dir, "definitions").rglob("*.sqlx")):
            action = load_action(path)
            for a in [action, *builtin_assertions(action)]:
                if a.name in actions:
                    raise SqlxError(f"acao duplicada: {a.name}")
                actions[a.name] = a
        return cls(actions)

    def targets(self) -> dict[str, str]:
        t = {f"raw_{e}": f"{RAW_SCHEMA}.raw_{e}" for e in ENTITIES}
        t.update({name: a.target for name, a in self.actions.items()})
        return t

    def order(self) -> list[Action]:
        graph = {n: [r for r in a.refs if r in self.actions] for n, a in self.actions.items()}
        return [self.actions[n] for n in TopologicalSorter(graph).static_order()]


@dataclass
class RunResult:
    tables: dict[str, int] = field(default_factory=dict)
    assertions: dict[str, int] = field(default_factory=dict)

    @property
    def failed_assertions(self) -> dict[str, int]:
        return {k: v for k, v in self.assertions.items() if v}


def connect(db_path: str | Path = ":memory:") -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(str(db_path))
    con.execute("SET TimeZone = 'UTC'")
    return con


def register_landing(con: duckdb.DuckDBPyConnection, landing_dir: Path) -> None:
    """Cria a camada raw como views sobre a landing zone (equivalente a tabelas externas no GCS)."""
    con.execute(f"CREATE SCHEMA IF NOT EXISTS {RAW_SCHEMA}")
    for entity in ENTITIES:
        folder = Path(landing_dir) / entity
        if any(folder.glob("*/*.parquet")):
            src = f"read_parquet('{folder.as_posix()}/*/*.parquet', union_by_name = true)"
        elif any(folder.glob("*/*.csv")):
            src = f"read_csv('{folder.as_posix()}/*/*.csv', all_varchar = true, union_by_name = true, header = true)"
        else:
            raise FileNotFoundError(f"nenhum arquivo para '{entity}' em {folder}")
        con.execute(f"CREATE OR REPLACE VIEW {RAW_SCHEMA}.raw_{entity} AS SELECT * FROM {src}")


def _exists(con: duckdb.DuckDBPyConnection, action: Action) -> bool:
    return bool(con.execute(
        "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
        [action.schema, action.name],
    ).fetchone()[0])


def run_project(
    con: duckdb.DuckDBPyConnection,
    project: Project,
    full_refresh: bool = False,
) -> RunResult:
    """Executa todas as acoes em ordem topologica, como ``dataform run``."""
    targets = project.targets()
    result = RunResult()
    for action in project.order():
        con.execute(f"CREATE SCHEMA IF NOT EXISTS {action.schema}")
        if action.type == "assertion":
            sql = compile_sql(action, targets)
            result.assertions[action.name] = con.execute(f"SELECT COUNT(*) FROM ({sql})").fetchone()[0]
            continue
        if action.type == "view":
            con.execute(f"CREATE OR REPLACE VIEW {action.target} AS {compile_sql(action, targets)}")
        elif action.type == "incremental" and not full_refresh and _exists(con, action):
            sql = compile_sql(action, targets, incremental=True)
            con.execute(f"CREATE OR REPLACE TEMP TABLE _incoming AS {sql}")
            keys = action.config.get("uniqueKey") or []
            if keys:  # semantica de MERGE: substitui linhas com a mesma chave
                cond = " AND ".join(f"t.{k} = s.{k}" for k in keys)
                con.execute(f"DELETE FROM {action.target} t WHERE EXISTS (SELECT 1 FROM _incoming s WHERE {cond})")
            con.execute(f"INSERT INTO {action.target} BY NAME SELECT * FROM _incoming")
            con.execute("DROP TABLE _incoming")
        elif action.type in ("table", "incremental"):
            con.execute(f"CREATE OR REPLACE TABLE {action.target} AS {compile_sql(action, targets)}")
        else:
            raise SqlxError(f"tipo de acao nao suportado: {action.type}")
        result.tables[action.target] = con.execute(f"SELECT COUNT(*) FROM {action.target}").fetchone()[0]
    return result
