"""Règles de qualité du référentiel clients."""

import great_expectations as gx


USER_COLUMNS = [
    "id",
    "current_age",
    "retirement_age",
    "birth_year",
    "birth_month",
    "gender",
    "per_capita_income",
    "yearly_income",
    "total_debt",
    "credit_score",
    "num_credit_cards",
]

INTEGER_COLUMNS = [
    "current_age",
    "retirement_age",
    "birth_year",
    "birth_month",
    "credit_score",
    "num_credit_cards",
]

MONEY_COLUMNS = [
    "per_capita_income",
    "yearly_income",
    "total_debt",
]


def users_common_expectations():

    expectations = [
        gx.expectations.ExpectTableColumnsToMatchSet(
            column_set=USER_COLUMNS
        ),
        gx.expectations.ExpectTableRowCountToBeBetween(
            min_value=1
        ),
        gx.expectations.ExpectColumnValuesToBeUnique(
            column="id"
        ),
    ]

    for column in USER_COLUMNS:

        expectations.append(
            gx.expectations.ExpectColumnValuesToNotBeNull(
                column=column
            )
        )

    return expectations


def users_bronze_expectations():

    expectations = users_common_expectations()

    for column in INTEGER_COLUMNS:

        expectations.append(
            gx.expectations.ExpectColumnValuesToMatchRegex(
                column=column,
                regex=r"^[0-9]+$"
            )
        )

    for column in MONEY_COLUMNS:

        expectations.append(
            gx.expectations.ExpectColumnValuesToMatchRegex(
                column=column,
                regex=r"^\$-?[0-9]+(?:\.[0-9]{1,2})?$"
            )
        )

    expectations.append(
        gx.expectations.ExpectColumnValuesToBeInSet(
            column="gender",
            value_set=["Female", "Male"]
        )
    )

    return expectations


def users_silver_expectations():

    expectations = users_common_expectations()

    expectations.extend([

        gx.expectations.ExpectColumnValuesToMatchRegex(
            column="id",
            regex=r"^[a-f0-9]{64}$"
        ),

        gx.expectations.ExpectColumnValuesToBeInSet(
            column="gender",
            value_set=["FEMALE", "MALE"]
        ),

        gx.expectations.ExpectColumnValuesToBeBetween(
            column="current_age",
            min_value=0
        ),

        gx.expectations.ExpectColumnValuesToBeBetween(
            column="retirement_age",
            min_value=1
        ),

        gx.expectations.ExpectColumnValuesToBeBetween(
            column="birth_year",
            min_value=1000,
            max_value=9999
        ),

        gx.expectations.ExpectColumnValuesToBeBetween(
            column="birth_month",
            min_value=1,
            max_value=12
        ),

        gx.expectations.ExpectColumnValuesToBeBetween(
            column="credit_score",
            min_value=300,
            max_value=850
        ),

        gx.expectations.ExpectColumnValuesToBeBetween(
            column="num_credit_cards",
            min_value=0
        ),

        gx.expectations.ExpectColumnValuesToBeBetween(
            column="total_debt",
            min_value=0
        ),

    ])

    return expectations