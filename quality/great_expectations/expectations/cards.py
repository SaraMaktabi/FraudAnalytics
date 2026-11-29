"""Règles de qualité du référentiel cartes bancaires."""

import great_expectations as gx


CARD_COLUMNS = [
    "id",
    "client_id",
    "card_brand",
    "card_type",
    "expires",
    "has_chip",
    "num_cards_issued",
    "credit_limit",
    "acct_open_date",
    "year_pin_last_changed",
    "card_on_dark_web",
]


def cards_common_expectations():

    expectations = [

        gx.expectations.ExpectTableColumnsToMatchSet(
            column_set=CARD_COLUMNS
        ),

        gx.expectations.ExpectTableRowCountToBeBetween(
            min_value=1
        ),

        gx.expectations.ExpectColumnValuesToBeUnique(
            column="id"
        ),

    ]

    for column in CARD_COLUMNS:

        expectations.append(
            gx.expectations.ExpectColumnValuesToNotBeNull(
                column=column
            )
        )

    return expectations


def cards_bronze_expectations():

    expectations = cards_common_expectations()

    expectations.extend([

        gx.expectations.ExpectColumnValuesToBeInSet(
            column="card_brand",
            value_set=[
                "Mastercard", "Visa", "Amex", "Discover"
            ]
        ),

        gx.expectations.ExpectColumnValuesToBeInSet(
            column="card_type",
            value_set=[
                "Debit", "Credit", "Debit (Prepaid)"
            ]
        ),

        gx.expectations.ExpectColumnValuesToBeInSet(
            column="has_chip",
            value_set=["YES", "NO"]
        ),

        gx.expectations.ExpectColumnValuesToBeInSet(
            column="card_on_dark_web",
            value_set=["Yes", "No"]
        ),

        gx.expectations.ExpectColumnValuesToMatchRegex(
            column="credit_limit",
            regex=r"^\$-?[0-9]+(?:\.[0-9]{1,2})?$"
        ),

    ])

    for column in ["expires", "acct_open_date"]:

        expectations.append(
            gx.expectations.ExpectColumnValuesToMatchRegex(
                column=column,
                regex=r"^(0[1-9]|1[0-2])/[0-9]{4}$"
            )
        )

    for column in [
        "num_cards_issued",
        "year_pin_last_changed"
    ]:

        expectations.append(
            gx.expectations.ExpectColumnValuesToMatchRegex(
                column=column,
                regex=r"^[0-9]+$"
            )
        )

    return expectations


def cards_silver_expectations():

    expectations = cards_common_expectations()

    for column in ["id", "client_id"]:

        expectations.append(
            gx.expectations.ExpectColumnValuesToMatchRegex(
                column=column,
                regex=r"^[a-f0-9]{64}$"
            )
        )

    expectations.extend([

        gx.expectations.ExpectColumnValuesToBeInSet(
            column="card_brand",
            value_set=[
                "MASTERCARD", "VISA", "AMEX", "DISCOVER"
            ]
        ),

        gx.expectations.ExpectColumnValuesToBeInSet(
            column="card_type",
            value_set=["DEBIT", "CREDIT", "PREPAID"]
        ),

        gx.expectations.ExpectColumnValuesToBeBetween(
            column="num_cards_issued",
            min_value=1
        ),

        gx.expectations.ExpectColumnValuesToBeBetween(
            column="credit_limit",
            min_value=0
        ),

        gx.expectations.ExpectColumnValuesToBeBetween(
            column="year_pin_last_changed",
            min_value=1000,
            max_value=9999
        ),

    ])

    return expectations