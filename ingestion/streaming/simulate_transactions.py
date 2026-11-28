"""Simulation progressive des transactions bancaires de 2019."""

from __future__ import annotations

import argparse
import csv
import os
import time
from pathlib import Path

import psycopg
from dotenv import load_dotenv


# ==========================================================
# 1. Configuration
# ==========================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

TRANSACTIONS_PATH = (
    PROJECT_ROOT / "data" / "prepared" / "transactions.csv"
)

load_dotenv(PROJECT_ROOT / ".env")

COLUMNS = [
    "id",
    "date",
    "client_id",
    "card_id",
    "amount",
    "use_chip",
    "merchant_id",
    "merchant_city",
    "merchant_state",
    "zip",
    "mcc",
    "errors",
]

NULLABLE_COLUMNS = {
    "merchant_state",
    "zip",
    "errors",
}


# ==========================================================
# 2. Connexion PostgreSQL
# ==========================================================

def get_connection():

    return psycopg.connect(
        host="127.0.0.1",
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname="banking_source",
        user=os.environ["POSTGRES_SUPERUSER"],
        password=os.environ["POSTGRES_SUPERUSER_PASSWORD"],
        connect_timeout=10,
    )


# ==========================================================
# 3. Lecture progressive du CSV
# ==========================================================

def read_transactions(limit=None):

    processed = 0

    with open(
        TRANSACTIONS_PATH,
        "r",
        encoding="utf-8",
        newline=""
    ) as file:

        reader = csv.DictReader(file)

        for row in reader:

            if not row["date"].startswith("2019-"):
                continue

            transaction = tuple(
                None
                if column in NULLABLE_COLUMNS
                and not row[column].strip()
                else row[column]
                for column in COLUMNS
            )

            yield transaction

            processed += 1

            if limit is not None and processed >= limit:
                break


# ==========================================================
# 4. Insertion dans PostgreSQL
# ==========================================================

INSERT_QUERY = """
    INSERT INTO public.transactions (
        id, date, client_id, card_id,
        amount, use_chip, merchant_id,
        merchant_city, merchant_state,
        zip, mcc, errors
    )
    VALUES (
        %s, %s, %s, %s,
        %s, %s, %s, %s,
        %s, %s, %s, %s
    )
    ON CONFLICT (id) DO NOTHING
"""


def insert_batch(connection, batch):

    with connection.cursor() as cursor:

        cursor.executemany(INSERT_QUERY, batch)

        inserted = cursor.rowcount

    connection.commit()

    return inserted


# ==========================================================
# 5. Simulation
# ==========================================================

def simulate(batch_size, interval, limit):

    total_processed = 0
    total_inserted = 0

    batch = []

    start_time = time.monotonic()

    print("========== SIMULATION BANCAIRE ==========")
    print(f"Taille des lots : {batch_size}")
    print(f"Intervalle : {interval} secondes")
    print(f"Limite : {limit or 'Toutes les transactions 2019'}")

    with get_connection() as connection:

        for transaction in read_transactions(limit):

            batch.append(transaction)

            if len(batch) >= batch_size:

                inserted = insert_batch(connection, batch)

                total_processed += len(batch)
                total_inserted += inserted

                print(
                    f"Traitées : {total_processed} | "
                    f"Insérées : {total_inserted} | "
                    f"Ignorées : {total_processed - total_inserted}"
                )

                batch.clear()

                if limit is not None and total_processed >= limit:
                    break

                time.sleep(interval)

        # Insertion du dernier lot incomplet

        if batch:

            inserted = insert_batch(connection, batch)

            total_processed += len(batch)
            total_inserted += inserted

    duration = time.monotonic() - start_time

    print("\n========== BILAN ==========")
    print(f"Transactions traitées : {total_processed}")
    print(f"Transactions insérées : {total_inserted}")
    print(f"Doublons ignorés : {total_processed - total_inserted}")
    print(f"Durée : {duration:.2f} secondes")


# ==========================================================
# 6. Arguments
# ==========================================================

def main():

    parser = argparse.ArgumentParser(description=__doc__)

    parser.add_argument(
        "--batch-size",
        type=int,
        default=100
    )

    parser.add_argument(
        "--interval",
        type=float,
        default=1.0
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=None
    )

    args = parser.parse_args()

    if args.batch_size <= 0:
        parser.error("--batch-size doit être positif")

    if args.interval < 0:
        parser.error("--interval doit être positif ou nul")

    if args.limit is not None and args.limit <= 0:
        parser.error("--limit doit être positif")

    simulate(
        batch_size=args.batch_size,
        interval=args.interval,
        limit=args.limit
    )


if __name__ == "__main__":
    main()
