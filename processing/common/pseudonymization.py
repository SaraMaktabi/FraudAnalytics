"""Pseudonymisation déterministe des identifiants bancaires."""

import hashlib
import hmac
import os

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def _validate_key(key: bytes) -> bytes:
    if not isinstance(key, bytes) or len(key) != 32:
        raise ValueError("La clé doit contenir 256 bits.")
    return key


def load_secret() -> bytes:

    value = os.environ.get("PSEUDONYMIZATION_KEY")

    if not value:
        raise RuntimeError(
            "PSEUDONYMIZATION_KEY est absente."
        )

    try:
        key = bytes.fromhex(value)
    except ValueError:
        raise RuntimeError(
            "Format de clé invalide."
        ) from None

    try:
        return _validate_key(key)
    except ValueError:
        raise RuntimeError(
            "La clé doit contenir 256 bits."
        ) from None


def pseudonymize(
    identifier: str,
    domain: str,
    key: bytes
) -> str:

    _validate_key(key)

    if domain not in {"client", "card"}:
        raise ValueError("Domaine inconnu.")

    if not isinstance(identifier, str) or not identifier.strip():
        raise ValueError("Identifiant invalide.")

    message = f"{domain}:{identifier}".encode("utf-8")

    return hmac.new(
        key,
        message,
        hashlib.sha256
    ).hexdigest()


def build_mapping(
    reference_df: DataFrame,
    id_column: str,
    domain: str,
    max_ids: int = 100000
) -> DataFrame:

    key = load_secret()

    identifiers = (
        reference_df
        .select(
            F.col(id_column).alias("original_id")
        )
        .distinct()
        .limit(max_ids + 1)
        .collect()
    )

    if len(identifiers) > max_ids:
        raise RuntimeError(
            "Référentiel trop volumineux."
        )

    mapping = [
        (
            row.original_id,
            pseudonymize(
                row.original_id,
                domain,
                key
            )
        )
        for row in identifiers
    ]

    return reference_df.sparkSession.createDataFrame(
        mapping,
        schema="original_id string, pseudonym string"
    )


def apply_mapping(
    df: DataFrame,
    mapping: DataFrame,
    id_column: str
) -> DataFrame:

    lookup = mapping.select(
        F.col("original_id").alias("_original_id"),
        F.col("pseudonym").alias("_pseudonym")
    )

    return (
        df.join(
            F.broadcast(lookup),
            df[id_column] == lookup["_original_id"],
            "left"
        )
        .drop(id_column, "_original_id")
        .withColumnRenamed("_pseudonym", id_column)
        .select(*df.columns)
    )
