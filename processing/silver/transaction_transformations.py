"""Transformations communes des transactions Silver."""

from pyspark.sql import functions as F

from processing.common.transformations import (
    clean_string,
    clean_money,
    parse_timestamp,
    normalize_category,
    normalize_transaction_type,
    normalize_zip,
)

from processing.common.pseudonymization import apply_mapping
from quality.validator import DataQualityError


def transform_transactions(
    df,
    client_mapping,
    card_mapping
):

    df = (
        df

        # Conversion des dates et montants
        .withColumn(
            "date",
            parse_timestamp(F.col("date"))
        )
        .withColumn(
            "amount",
            clean_money(F.col("amount"))
        )

        # Standardisation des modes de paiement
        .withColumn(
            "use_chip",
            normalize_transaction_type(
                F.col("use_chip")
            )
        )

        # Nettoyage des identifiants et informations marchandes
        .withColumn(
            "id",
            clean_string(F.col("id"))
        )
        .withColumn(
            "merchant_id",
            clean_string(F.col("merchant_id"))
        )
        .withColumn(
            "merchant_city",
            clean_string(F.col("merchant_city"))
        )
        .withColumn(
            "merchant_state",
            F.upper(
                clean_string(F.col("merchant_state"))
            )
        )
        .withColumn(
            "zip",
            normalize_zip(F.col("zip"))
        )
        .withColumn(
            "mcc",
            clean_string(F.col("mcc"))
        )

        # Standardisation des erreurs bancaires
        .withColumn(
            "errors",
            normalize_category(F.col("errors"))
        )

        # Métadonnée Silver
        .withColumn(
            "_processed_at",
            F.current_timestamp()
        )
    )

    # Pseudonymisation des clients
    df = apply_mapping(
        df,
        client_mapping,
        "client_id"
    )

    # Pseudonymisation des cartes
    df = apply_mapping(
        df,
        card_mapping,
        "card_id"
    )

    return df




def validate_transaction_relationships(
    transactions,
    users,
    cards,
    mcc
):

    users_lookup = users.select(
        F.col("id").alias("_user_id")
    )

    cards_lookup = cards.select(
        F.col("id").alias("_card_id"),
        F.col("client_id").alias("_card_owner")
    )

    mcc_lookup = mcc.select(
        F.col("mcc").alias("_mcc_code")
    )

    checked = (
        transactions

        .join(
            F.broadcast(users_lookup),
            transactions.client_id == users_lookup._user_id,
            "left"
        )

        .join(
            F.broadcast(cards_lookup),
            F.col("card_id") == F.col("_card_id"),
            "left"
        )

        .join(
            F.broadcast(mcc_lookup),
            F.col("mcc") == F.col("_mcc_code"),
            "left"
        )
    )

    checks = checked.agg(

        F.count(
            F.when(
                F.col("_user_id").isNull(), 1
            )
        ).alias("missing_users"),

        F.count(
            F.when(
                F.col("_card_id").isNull(), 1
            )
        ).alias("missing_cards"),

        F.count(
            F.when(
                F.col("_card_id").isNotNull()
                & ~F.col("client_id").eqNullSafe(
                    F.col("_card_owner")
                ),
                1
            )
        ).alias("invalid_card_owners"),

        F.count(
            F.when(
                F.col("_mcc_code").isNull(), 1
            )
        ).alias("missing_mcc"),

        F.count(
            F.when(
                ~F.year("date").eqNullSafe(F.col("year")),
                1
            )
        ).alias("invalid_year"),

    ).first().asDict()

    for name, count in checks.items():
        print(f"{name}: {count}")

    if any(count > 0 for count in checks.values()):

        raise DataQualityError(
            "Intégrité des transactions non conforme."
        )

    print("Intégrité référentielle : PASS")