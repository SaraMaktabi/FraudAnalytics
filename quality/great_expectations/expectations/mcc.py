"""Règles de qualité du référentiel MCC."""

import great_expectations as gx


def mcc_expectations():
    return [

        gx.expectations.ExpectTableColumnsToMatchSet(
            column_set=["mcc", "description"]
        ),

        gx.expectations.ExpectTableRowCountToBeBetween(
            min_value=1
        ),

        gx.expectations.ExpectColumnValuesToNotBeNull(
            column="mcc"
        ),

        gx.expectations.ExpectColumnValuesToBeUnique(
            column="mcc"
        ),

        gx.expectations.ExpectColumnValuesToMatchRegex(
            column="mcc",
            regex=r"^[0-9]{4}$"
        ),

        gx.expectations.ExpectColumnValuesToNotBeNull(
            column="description"
        ),

        gx.expectations.ExpectColumnValuesToMatchRegex(
            column="description",
            regex=r"\S"
        ),

    ]
