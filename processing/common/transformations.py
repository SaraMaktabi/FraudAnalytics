"""Fonctions communes de transformation Bronze vers Silver."""

from pyspark.sql import Column
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType


MONEY_TYPE = DecimalType(18, 2)


# ==========================================================
# 1. Nettoyage des chaînes
# ==========================================================

def clean_string(column: Column) -> Column:

    cleaned = F.trim(column)

    return F.when(
        cleaned == "",
        F.lit(None).cast("string")
    ).otherwise(cleaned)


# ==========================================================
# 2. Conversion des montants
# ==========================================================

def clean_money(column: Column) -> Column:

    cleaned = F.regexp_replace(
        clean_string(column),
        r"[$,]",
        ""
    )

    return cleaned.cast(MONEY_TYPE)


# ==========================================================
# 3. Conversion des dates de transaction
# ==========================================================

def parse_timestamp(column: Column) -> Column:

    return F.to_timestamp(
        clean_string(column),
        "yyyy-MM-dd HH:mm:ss"
    )


# ==========================================================
# 4. Conversion mois / année
# ==========================================================

def parse_month_year(
    column: Column,
    end_of_month: bool = False
) -> Column:

    parsed = F.to_date(
        F.concat(F.lit("01/"), clean_string(column)),
        "dd/MM/yyyy"
    )

    if end_of_month:
        return F.last_day(parsed)

    return parsed


# ==========================================================
# 5. Conversion des booléens
# ==========================================================

def parse_boolean(column: Column) -> Column:

    normalized = F.upper(clean_string(column))

    return (
        F.when(normalized == "YES", F.lit(True))
        .when(normalized == "NO", F.lit(False))
        .otherwise(F.lit(None).cast("boolean"))
    )


# ==========================================================
# 6. Standardisation des catégories
# ==========================================================

def normalize_category(column: Column) -> Column:

    return F.regexp_replace(
        F.upper(clean_string(column)),
        r"\s+",
        "_"
    )


# ==========================================================
# 7. Mode de transaction
# ==========================================================

def normalize_transaction_type(column: Column) -> Column:

    normalized = F.upper(clean_string(column))

    return (
        F.when(
            normalized == "CHIP TRANSACTION", "CHIP"
        )
        .when(
            normalized == "SWIPE TRANSACTION", "SWIPE"
        )
        .when(
            normalized == "ONLINE TRANSACTION", "ONLINE"
        )
        .otherwise(F.lit(None).cast("string"))
    )


# ==========================================================
# 8. Type de carte bancaire
# ==========================================================

def normalize_card_type(column: Column) -> Column:

    normalized = F.upper(clean_string(column))

    return (
        F.when(normalized == "DEBIT", "DEBIT")
        .when(normalized == "CREDIT", "CREDIT")
        .when(normalized == "DEBIT (PREPAID)", "PREPAID")
        .otherwise(F.lit(None).cast("string"))
    )


# ==========================================================
# 9. Nettoyage des codes postaux
# ==========================================================

def normalize_zip(column: Column) -> Column:

    return F.regexp_replace(
        clean_string(column),
        r"\.0+$",
        ""
    )