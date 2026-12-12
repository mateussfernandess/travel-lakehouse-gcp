"""Gerador de dados sinteticos de viagens corporativas.

Todos os dados sao 100% ficticios e deterministicos (dado um ``seed``).
Cada execucao produz um *lote* (batch) que simula a extracao de um sistema
de viagens e a entrega na zona de landing (equivalente a um bucket GCS):

    <output>/<entidade>/batch=0001/<entidade>.csv

Lotes posteriores trazem novas viagens, reenvios duplicados e correcoes de
despesas ja enviadas, para exercitar a deduplicacao e os modelos incrementais.

Uso:
    python -m travel_lakehouse.generator --output data/landing --batch 1
"""

from __future__ import annotations

import argparse
import csv
import random
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path

ENTITIES = (
    "cost_centers",
    "employees",
    "travel_policies",
    "trips",
    "flight_bookings",
    "hotel_bookings",
    "expenses",
)

FIRST_NAMES = [
    "Ana", "Bruno", "Carla", "Diego", "Elisa", "Fabio", "Gabriela", "Hugo",
    "Iris", "Joao", "Karen", "Lucas", "Marina", "Nicolas", "Olivia", "Paulo",
    "Renata", "Samuel", "Tatiana", "Vitor",
]
LAST_NAMES = [
    "Almeida", "Barros", "Campos", "Duarte", "Esteves", "Freitas", "Gomes",
    "Lima", "Moraes", "Nunes", "Pires", "Rocha", "Siqueira", "Teixeira",
]
DEPARTMENTS = [
    ("Vendas", "SUDESTE"), ("Vendas", "SUL"), ("Vendas", "NORDESTE"),
    ("Engenharia", "SUDESTE"), ("Operacoes", "CENTRO-OESTE"),
    ("Marketing", "SUDESTE"), ("Financeiro", "SUDESTE"), ("Diretoria", "SUDESTE"),
]
CITIES = [
    "Sao Paulo", "Rio de Janeiro", "Belo Horizonte", "Curitiba", "Porto Alegre",
    "Recife", "Salvador", "Brasilia", "Fortaleza", "Manaus",
    "Buenos Aires", "Santiago", "Lisboa", "Miami",
]
INTERNATIONAL = {"Buenos Aires", "Santiago", "Lisboa", "Miami"}
AIRLINES = ["Aurora Air", "Cruzeiro do Sul Linhas", "Horizonte Aereo", "Atlantica Air"]
HOTEL_BRANDS = ["Hotel Mirante", "Pousada Central", "Grand Palmeiras", "Hotel Ipe", "Executive Inn"]
EXPENSE_CATEGORIES = ["MEAL", "TAXI", "RIDE_APP", "PARKING", "TOLL", "LAUNDRY", "INTERNET"]
PURPOSES = ["CLIENT_VISIT", "TRAINING", "CONFERENCE", "INTERNAL_MEETING", "IMPLEMENTATION"]
JOB_LEVELS = ["L1", "L2", "L3", "L4", "L5"]

# Politicas de viagem ficticias por nivel de cargo.
POLICIES = {
    "L1": dict(max_flight_fare_brl=1500, max_hotel_nightly_brl=350, business_class_allowed=False, min_advance_days=14),
    "L2": dict(max_flight_fare_brl=1800, max_hotel_nightly_brl=420, business_class_allowed=False, min_advance_days=14),
    "L3": dict(max_flight_fare_brl=2500, max_hotel_nightly_brl=550, business_class_allowed=False, min_advance_days=10),
    "L4": dict(max_flight_fare_brl=6000, max_hotel_nightly_brl=800, business_class_allowed=True, min_advance_days=7),
    "L5": dict(max_flight_fare_brl=12000, max_hotel_nightly_brl=1200, business_class_allowed=True, min_advance_days=3),
}

BASE_EXTRACTION = datetime(2026, 1, 1, 3, 0, 0)
N_COST_CENTERS = len(DEPARTMENTS)
N_EMPLOYEES = 60


@dataclass
class Batch:
    """Lote gerado: nome da entidade -> lista de linhas (dicts)."""

    number: int
    extracted_at: str
    tables: dict[str, list[dict]] = field(default_factory=dict)


def _extracted_at(batch: int) -> str:
    return (BASE_EXTRACTION + timedelta(days=30 * (batch - 1))).isoformat(sep=" ")


def _dimensions(extracted_at: str) -> dict[str, list[dict]]:
    """Dimensoes sao enviadas como snapshot completo em todo lote."""
    rng = random.Random(42)  # dimensoes estaveis entre lotes
    cost_centers = [
        {
            "cost_center_id": f"CC-{i + 1:03d}",
            "cost_center_name": f"{dept} {region.title()}",
            "department": dept,
            "region": region,
            "monthly_budget_brl": f"{rng.randrange(40, 160) * 1000:.2f}",
            "extracted_at": extracted_at,
        }
        for i, (dept, region) in enumerate(DEPARTMENTS)
    ]
    employees = []
    for i in range(N_EMPLOYEES):
        cc = cost_centers[i % N_COST_CENTERS]
        level = "L5" if cc["department"] == "Diretoria" else rng.choices(JOB_LEVELS[:4], [35, 30, 25, 10])[0]
        employees.append(
            {
                "employee_id": f"EMP-{i + 1:04d}",
                "full_name": f"{rng.choice(FIRST_NAMES)} {rng.choice(LAST_NAMES)}",
                "cost_center_id": cc["cost_center_id"],
                "job_level": level,
                "home_city": rng.choice(CITIES[:10]),
                "extracted_at": extracted_at,
            }
        )
    policies = [
        {
            "job_level": level,
            "max_flight_fare_brl": f"{p['max_flight_fare_brl']:.2f}",
            "max_hotel_nightly_brl": f"{p['max_hotel_nightly_brl']:.2f}",
            "business_class_allowed": str(p["business_class_allowed"]).lower(),
            "min_advance_days": str(p["min_advance_days"]),
            "extracted_at": extracted_at,
        }
        for level, p in POLICIES.items()
    ]
    return {"cost_centers": cost_centers, "employees": employees, "travel_policies": policies}


def _facts(rng: random.Random, batch: int, n_trips: int, employees: list[dict], extracted_at: str):
    trips, flights, hotels, expenses = [], [], [], []
    window_start = date(2026, 1, 5) + timedelta(days=30 * (batch - 1))
    for i in range(n_trips):
        emp = rng.choice(employees)
        trip_id = f"TRP-{batch:02d}{i + 1:05d}"
        origin = emp["home_city"]
        domestic = [c for c in CITIES if c != origin and c not in INTERNATIONAL]
        destination = rng.choice(sorted(INTERNATIONAL)) if rng.random() < 0.12 else rng.choice(domestic)
        start = window_start + timedelta(days=rng.randrange(0, 60))
        nights = rng.choice([1, 1, 2, 2, 3, 4, 5]) + (3 if destination in INTERNATIONAL else 0)
        end = start + timedelta(days=nights)
        status = rng.choices(["APPROVED", "CANCELLED", "PENDING"], [85, 8, 7])[0]
        requested = start - timedelta(days=rng.randrange(1, 30))
        invalid_dates = rng.random() < 0.02  # dado sujo: fim antes do inicio
        trips.append(
            {
                "trip_id": trip_id,
                "employee_id": emp["employee_id"],
                "origin_city": origin,
                "destination_city": destination,
                "start_date": start.isoformat(),
                "end_date": (start - timedelta(days=2) if invalid_dates else end).isoformat(),
                "purpose": rng.choice(PURPOSES),
                "status": status.lower() if rng.random() < 0.05 else status,  # dado sujo: caixa
                "requested_at": requested.isoformat(),
                "extracted_at": extracted_at,
            }
        )
        if status != "APPROVED" or invalid_dates:
            continue

        intl = destination in INTERNATIONAL
        level = emp["job_level"]
        cabin = "BUSINESS" if (intl and level in ("L4", "L5") and rng.random() < 0.6) or rng.random() < 0.03 else "ECONOMY"
        base_fare = rng.uniform(1800, 4800) if intl else rng.uniform(380, 1500)
        fare = base_fare * (2.4 if cabin == "BUSINESS" else 1.0)
        booked = start - timedelta(days=rng.randrange(6, 50))
        flights.append(
            {
                "flight_booking_id": f"FLT-{batch:02d}{i + 1:05d}",
                "trip_id": trip_id,
                "airline": rng.choice(AIRLINES),
                "cabin_class": cabin.lower() if rng.random() < 0.05 else cabin,
                "fare_brl": f"{fare:.2f}",
                "booked_at": booked.isoformat(),
                "extracted_at": extracted_at,
            }
        )
        nightly = rng.uniform(170, 440) * (1.25 if intl else 1.0)
        hotels.append(
            {
                "hotel_booking_id": f"HTL-{batch:02d}{i + 1:05d}",
                "trip_id": trip_id,
                "hotel_name": f"{rng.choice(HOTEL_BRANDS)} {destination}",
                "city": destination,
                "check_in": start.isoformat(),
                "check_out": end.isoformat(),
                "nightly_rate_brl": f"{nightly:.2f}",
                "booked_at": booked.isoformat(),
                "extracted_at": extracted_at,
            }
        )
        currency = "USD" if destination in {"Miami", "Buenos Aires", "Santiago"} else "EUR" if destination == "Lisboa" else "BRL"
        for j in range(rng.randrange(1, 6)):
            amount = rng.uniform(15, 250) if currency == "BRL" else rng.uniform(5, 60)
            row = {
                "expense_id": f"EXP-{batch:02d}{i + 1:05d}-{j + 1}",
                "trip_id": trip_id,
                "category": rng.choice(EXPENSE_CATEGORIES),
                "amount": f"{amount:.2f}",
                "currency": currency,
                "expense_date": (start + timedelta(days=rng.randrange(0, nights + 1))).isoformat(),
                "extracted_at": extracted_at,
            }
            r = rng.random()
            if r < 0.02:
                row["amount"] = ""  # dado sujo: valor ausente
            elif r < 0.03:
                row["amount"] = f"-{row['amount']}"  # dado sujo: valor negativo
            elif r < 0.06:
                row["category"] = f" {row['category'].lower()} "  # dado sujo: formatacao
            expenses.append(row)
    return trips, flights, hotels, expenses


def generate_batch(batch: int = 1, n_trips: int = 300, seed: int = 7) -> Batch:
    """Gera um lote deterministico de dados sinteticos."""
    if batch < 1:
        raise ValueError("batch deve ser >= 1")
    extracted_at = _extracted_at(batch)
    tables = _dimensions(extracted_at)
    rng = random.Random(seed * 1000 + batch)
    trips, flights, hotels, expenses = _facts(rng, batch, n_trips, tables["employees"], extracted_at)

    # Dado sujo: reenvio de linhas identicas dentro do mesmo lote.
    for rows in (trips, expenses):
        rows.extend(dict(r) for r in rng.sample(rows, k=max(1, len(rows) // 50)))

    # Lotes > 1 trazem correcoes de despesas do lote anterior (mesmo expense_id).
    if batch > 1:
        previous = generate_batch(batch - 1, n_trips, seed).tables["expenses"]
        valid_prev = [e for e in previous if e["amount"] and not e["amount"].startswith("-")]
        for old in rng.sample(valid_prev, k=min(10, len(valid_prev))):
            fixed = dict(old, extracted_at=extracted_at)
            fixed["amount"] = f"{float(old['amount']) * 1.1:.2f}"
            fixed["category"] = old["category"].strip().upper()
            expenses.append(fixed)

    tables.update(trips=trips, flight_bookings=flights, hotel_bookings=hotels, expenses=expenses)
    return Batch(number=batch, extracted_at=extracted_at, tables=tables)


def write_batch(batch: Batch, output: Path, fmt: str = "csv") -> list[Path]:
    """Escreve o lote na landing zone, uma pasta por entidade/lote."""
    written = []
    for entity in ENTITIES:
        rows = batch.tables[entity]
        folder = Path(output) / entity / f"batch={batch.number:04d}"
        folder.mkdir(parents=True, exist_ok=True)
        csv_path = folder / f"{entity}.csv"
        with csv_path.open("w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
            writer.writeheader()
            writer.writerows(rows)
        if fmt == "parquet":
            import duckdb

            pq_path = csv_path.with_suffix(".parquet")
            duckdb.execute(
                f"COPY (SELECT * FROM read_csv('{csv_path.as_posix()}', all_varchar=true)) "
                f"TO '{pq_path.as_posix()}' (FORMAT parquet)"
            )
            csv_path.unlink()
            written.append(pq_path)
        else:
            written.append(csv_path)
    return written


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Gera dados sinteticos de viagens corporativas.")
    parser.add_argument("--output", default="data/landing", type=Path)
    parser.add_argument("--batch", default=1, type=int, help="numero do lote (1, 2, ...)")
    parser.add_argument("--trips", default=300, type=int, help="viagens por lote")
    parser.add_argument("--seed", default=7, type=int)
    parser.add_argument("--format", default="csv", choices=["csv", "parquet"])
    args = parser.parse_args(argv)

    batch = generate_batch(args.batch, args.trips, args.seed)
    paths = write_batch(batch, args.output, args.format)
    for entity in ENTITIES:
        print(f"{entity:<16} {len(batch.tables[entity]):>6} linhas")
    print(f"Lote {batch.number} gravado em {args.output} ({len(paths)} arquivos)")


if __name__ == "__main__":
    main()
