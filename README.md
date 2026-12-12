# ✈️ travel-lakehouse-gcp

Lakehouse de **viagens corporativas** com arquitetura medallion (bronze → silver → gold),
modelado para **BigQuery + Dataform** e validado **localmente com DuckDB + pytest**, sem
precisar de nenhum projeto GCP.

> ⚠️ Todos os dados são **100% sintéticos**, gerados por script (`seed` fixo). Empresas,
> pessoas, companhias aéreas, hotéis, políticas e câmbio são fictícios. Nenhum projeto
> GCP real é referenciado: `your-gcp-project` e `your-landing-bucket` são placeholders.

---

## 🎯 O que este projeto demonstra

- 🏭 **Gerador de dados sintéticos** em Python (CSV ou Parquet) com *dados sujos* propositais:
  reenvios duplicados, valores ausentes/negativos, códigos com caixa e espaços errados,
  viagens com datas inválidas e **correções de despesas** em lotes posteriores.
- 🧱 **Projeto Dataform** (`workflow_settings.yaml` + SQLX) em camadas:
  - **raw**: declarações de tabelas externas sobre a landing zone no GCS;
  - **bronze**: cópia fiel, *append-only*, **incremental por watermark** (`_extracted_at`);
  - **silver**: tipagem, limpeza, deduplicação (`QUALIFY ROW_NUMBER()`), conversão de moeda e
    **incrementais com `uniqueKey` (MERGE)**;
  - **gold**: dimensão, fatos e marts prontos para BI.
- ✅ **Qualidade de dados**: assertions embutidas (`uniqueKey`, `nonNull`, `rowConditions`)
  e assertions customizadas (órfãos e reconciliação gold × silver).
- 🦆 **Teste local sem nuvem**: um mini-compilador de SQLX traduz `ref()`, `self()`,
  `when(incremental())`, helpers e diferenças de dialeto para o DuckDB e executa o grafo
  inteiro em ordem topológica, incluindo as assertions.
- 🔁 **CI pronto** (GitHub Actions em `ci/github-actions-ci.yml`): `pytest` + `dataform compile` com a CLI oficial.

## 🏗️ Arquitetura

```mermaid
flowchart LR
    subgraph SRC["🧪 Fonte sintética"]
        GEN["generator.py<br/>lotes CSV/Parquet"]
    end

    subgraph GCS["☁️ Cloud Storage (landing)"]
        LAND["landing/&lt;entidade&gt;/batch=NNNN/*.csv"]
    end

    subgraph BQ["🔷 BigQuery + Dataform"]
        RAW["travel_raw<br/>tabelas externas (STRING)"]
        BRZ["travel_bronze<br/>incremental append<br/>+ _extracted_at / _loaded_at"]
        SLV["travel_silver<br/>tipado · limpo · dedup<br/>MERGE por uniqueKey"]
        GLD["travel_gold<br/>dim_employee · fct_trip_cost<br/>fct_policy_violations · marts"]
        AST["travel_assertions<br/>qualidade de dados"]
    end

    BI["📊 BI<br/>Looker Studio / Looker"]

    GEN --> LAND --> RAW --> BRZ --> SLV --> GLD --> BI
    SLV -.-> AST
    GLD -.-> AST

    subgraph LOCAL["🦆 Validação local (sem GCP)"]
        DUCK["DuckDB + mini-compilador SQLX<br/>pytest"]
    end
    LAND -. mesmos arquivos .-> DUCK
    BQ -. mesmos SQLX .-> DUCK
```

### 🗂️ Modelo de dados (gold)

```mermaid
erDiagram
    dim_employee ||--o{ fct_trip_cost : "employee_id"
    fct_trip_cost ||--o{ fct_policy_violations : "trip_id"
    fct_trip_cost }o--|| mart_cost_center_monthly : "cost_center_id + trip_month"
    fct_trip_cost }o--|| mart_policy_compliance : "cost_center_id"

    dim_employee {
        string employee_id PK
        string cost_center_id
        string job_level
        numeric max_flight_fare_brl
        numeric max_hotel_nightly_brl
        bool business_class_allowed
    }
    fct_trip_cost {
        string trip_id PK
        date trip_month
        numeric flight_cost_brl
        numeric hotel_cost_brl
        numeric expense_cost_brl
        numeric total_cost_brl
    }
    fct_policy_violations {
        string trip_id
        string booking_id
        string violation_type
        numeric actual_value
        numeric policy_limit
    }
    mart_cost_center_monthly {
        string cost_center_id
        date trip_month
        numeric total_cost_brl
        numeric budget_utilization_pct
        int policy_violations
    }
    mart_policy_compliance {
        string cost_center_id PK
        int trips_with_violation
        numeric excess_spend_brl
        numeric compliance_rate_pct
    }
```

| Tabela gold | Grão | Para que serve |
|---|---|---|
| `dim_employee` | colaborador | centro de custo + limites da política do nível do cargo |
| `fct_trip_cost` | viagem aprovada | custo aéreo + hotel + despesas (convertidas para BRL) |
| `fct_policy_violations` | violação | tarifa acima do limite, classe executiva não permitida, diária acima do limite, compra sem antecedência |
| `mart_cost_center_monthly` | centro de custo × mês | gasto vs. orçamento mensal e nº de violações |
| `mart_policy_compliance` | centro de custo | taxa de conformidade e gasto excedente |

## 🚀 Como rodar (local, sem GCP)

Pré-requisitos: Python 3.10+ (testado em 3.12 e 3.14). Node 20+ é opcional (só para `dataform compile`).

```bash
# 1. Clonar e criar o ambiente virtual
git clone https://github.com/mateussfernandess/travel-lakehouse-gcp.git
cd travel-lakehouse-gcp
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -e ".[dev]"

# 2. Gerar o primeiro lote sintético na landing zone local (data/landing)
python -m travel_lakehouse.generator --batch 1
#    (opcional) --format parquet  |  --trips 1000  |  --seed 42

# 3. Rodar o pipeline completo no DuckDB (bronze -> silver -> gold + assertions)
python -m travel_lakehouse.pipeline --full-refresh

# 4. Simular a chegada de um novo lote e rodar de forma incremental
python -m travel_lakehouse.generator --batch 2
python -m travel_lakehouse.pipeline

# 5. Rodar os testes
pytest
```

Saída esperada (resumida):

```text
Tabelas
  travel_bronze.bronze_expenses                     809 linhas
  travel_silver.silver_expenses                     777 linhas
  travel_gold.fct_trip_cost                         256 linhas
  ...
Assertions
  [    ok] silver_expenses_assertions_uniqueKey_0
  [    ok] assert_gold_reconciles_with_silver
  ...
Pipeline concluido: 20 tabelas, 34 assertions ok
```

Explorar os resultados:

```bash
# SQL DuckDB gerado a partir de um SQLX
python -m travel_lakehouse.pipeline --compile fct_trip_cost

# Consultar o banco local
python -c "import duckdb; print(duckdb.connect('data/lakehouse.duckdb').sql('SELECT * FROM travel_gold.mart_policy_compliance'))"
```

As variáveis `LANDING_DIR` e `DUCKDB_PATH` (ver `.env.example`) alteram os caminhos padrão.

### 🔷 Compilar o projeto Dataform (opcional, sem credenciais)

```bash
cd dataform
npx -y @dataform/cli@3.0.8 compile
# apontando para outro projeto/dataset raw, sem editar arquivos:
npx -y @dataform/cli@3.0.8 compile --default-database="$GCP_PROJECT_ID" --vars=raw_dataset=travel_raw
```

`compile` apenas valida o grafo e gera o SQL BigQuery; nada é executado na nuvem.
Para um deploy real seria preciso criar as tabelas externas (`infra/bigquery/external_tables.sql`),
configurar credenciais e rodar `dataform run`, o que está **fora do escopo** deste repositório.

## 🧠 Decisões de modelagem

- **Raw como tabela externa, bronze materializada**: o bronze guarda tudo como `STRING` +
  `_extracted_at`/`_loaded_at`, particionado por data de extração; é a trilha de auditoria.
- **Watermark incremental**: bronze e silver processam apenas `_extracted_at > MAX(...)` da tabela destino.
- **MERGE por `uniqueKey`** em `silver_trips` e `silver_expenses`: uma despesa reenviada com
  valor corrigido substitui a versão anterior (testado em `test_incremental_run_merges_new_batch`).
- **Deduplicação** com `QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY _extracted_at DESC) = 1`.
- **Helpers de dialeto** (`includes/helpers.js`): `daysBetween` e `monthStart` têm equivalentes DuckDB no
  runner local; um teste garante que os dois lados expõem as mesmas funções.
- **Câmbio fictício e fixo** (`ref_fx_rates`) para converter USD/EUR em BRL.

### 🦆 Como funciona a validação local

`src/travel_lakehouse/dataform_local.py` lê cada `.sqlx`, extrai o bloco `config`, resolve
`${ref()}`, `${self()}`, `${when(incremental(), ...)}` e `${helpers.*}`, aplica uma tradução
mínima de dialeto (`SAFE_CAST → TRY_CAST`, `NUMERIC → DECIMAL`, `* EXCEPT → * EXCLUDE`) e
executa as ações em ordem topológica. Tabelas incrementais seguem a mesma semântica do
Dataform (primeira execução cria a tabela; as seguintes fazem *append* ou *delete + insert*
por `uniqueKey`). As assertions embutidas são geradas como queries que devem retornar zero linhas.

## 📁 Estrutura de pastas

```text
travel-lakehouse-gcp/
├── dataform/
│   ├── workflow_settings.yaml        # config de exemplo (placeholders)
│   ├── includes/helpers.js           # helpers SQL (dialeto)
│   └── definitions/
│       ├── sources/raw_sources.js    # declarations da camada raw
│       ├── bronze/                   # 7 tabelas incrementais append-only
│       ├── silver/                   # limpeza, tipagem, dedup, câmbio, MERGE
│       ├── gold/                     # dim, fatos e marts
│       └── assertions/               # qualidade de dados customizada
├── infra/bigquery/external_tables.sql  # DDL de exemplo das tabelas externas (não executado)
├── src/travel_lakehouse/
│   ├── generator.py                  # gerador de dados sintéticos
│   ├── dataform_local.py             # mini-compilador SQLX -> DuckDB + runner
│   └── pipeline.py                   # CLI do pipeline local
├── tests/                            # pytest (gerador, compilador, pipeline, incremental)
├── ci/github-actions-ci.yml          # workflow de CI (copiar para .github/workflows/)
├── .env.example
└── pyproject.toml
```

## 🧪 Testes

```bash
pytest -v
```

Cobrem: determinismo e integridade referencial do gerador, injeção de dados sujos, parser de
`config`, compilação full × incremental, geração de assertions, equivalência dos helpers,
execução completa com todas as assertions passando, deduplicação, conversão de moeda,
reconciliação gold × silver, regras de política recalculadas de forma independente e
o ciclo incremental com dois lotes (append, MERGE e idempotência).

## 🛣️ Próximos passos

- [ ] Ativar o CI: mover `ci/github-actions-ci.yml` para `.github/workflows/ci.yml`.
- [ ] Quarentena: enviar registros rejeitados na silver para tabelas `*_rejected` com o motivo.
- [ ] Câmbio diário (tabela de cotações sintéticas por data) em vez de taxa fixa.
- [ ] SCD tipo 2 para colaboradores (mudança de centro de custo / nível).
- [ ] Documentação de colunas (`columns: {}`) e tags de política no BigQuery.
- [ ] Workflow de deploy (Dataform release configs + Cloud Composer/Workflows) e dashboard no Looker Studio.
- [ ] Testes de contrato de schema da landing zone.

## 📄 Licença

[MIT](LICENSE) © 2026 Mateus Fernandes
