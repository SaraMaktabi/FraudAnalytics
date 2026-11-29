"""Règles de qualité des transactions bancaires."""

import great_expectations as gx


REQUIRED_COLUMNS = [
    "id",
    "date",
    "client_id",
    "card_id",
    "amount",
    "use_chip",
    "merchant_id",
    "merchant_city",
    "mcc",
    "year",
]

BUSINESS_COLUMNS = REQUIRED_COLUMNS + [
    "merchant_state",
    "zip",
    "errors",
]


def transactions_common_expectations(years):

    expectations = [
        gx.expectations.ExpectTableColumnsToMatchSet(
            column_set=BUSINESS_COLUMNS
        ),

        gx.expectations.ExpectTableRowCountToBeBetween(
            min_value=1
        ),

        gx.expectations.ExpectColumnValuesToBeUnique(
            column="id"
        ),

        gx.expectations.ExpectColumnValuesToBeInSet(
            column="year",
            value_set=years
        ),

        gx.expectations.ExpectColumnValuesToMatchRegex(
            column="mcc",
            regex=r"^[0-9]{4}$"
        ),
    ]

    for column in REQUIRED_COLUMNS:

        expectations.append(
            gx.expectations.ExpectColumnValuesToNotBeNull(
                column=column
            )
        )

    for column in [
        "id",
        "client_id",
        "card_id",
        "merchant_id",
        "merchant_city",
    ]:

        expectations.append(
            gx.expectations.ExpectColumnValuesToMatchRegex(
                column=column,
                regex=r"\S"
            )
        )

    return expectations


def transactions_bronze_expectations(years):

    expectations = transactions_common_expectations(years)

    expectations.extend([

        gx.expectations.ExpectColumnValuesToMatchRegex(
            column="date",
            regex=r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$"
        ),

        gx.expectations.ExpectColumnValuesToMatchRegex(
            column="amount",
            regex=r"^\$-?[0-9]+(?:\.[0-9]{1,2})?$"
        ),

        gx.expectations.ExpectColumnValuesToBeInSet(
            column="use_chip",
            value_set=[
                "Chip Transaction",
                "Swipe Transaction",
                "Online Transaction",
            ]
        ),

    ])

    return expectations


def transactions_silver_expectations(years):

    expectations = transactions_common_expectations(years)

    expectations.append(
        gx.expectations.ExpectColumnValuesToBeInSet(
            column="use_chip",
            value_set=["CHIP", "SWIPE", "ONLINE"]
        )
    )

    for column in ["client_id", "card_id"]:

        expectations.append(
            gx.expectations.ExpectColumnValuesToMatchRegex(
                column=column,
                regex=r"^[a-f0-9]{64}$"
            )
        )

    return expectations