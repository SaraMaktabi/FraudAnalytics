"""Règles de qualité des labels de fraude."""

import great_expectations as gx


LABEL_COLUMNS = [
    "transaction_id",
    "is_fraud",
]


def labels_expectations():

    return [

        gx.expectations.ExpectTableColumnsToMatchSet(
            column_set=LABEL_COLUMNS
        ),

        gx.expectations.ExpectTableRowCountToBeBetween(
            min_value=1
        ),

        gx.expectations.ExpectColumnValuesToNotBeNull(
            column="transaction_id"
        ),

        gx.expectations.ExpectColumnValuesToBeUnique(
            column="transaction_id"
        ),

        gx.expectations.ExpectColumnValuesToMatchRegex(
            column="transaction_id",
            regex=r"\S"
        ),

        gx.expectations.ExpectColumnValuesToNotBeNull(
            column="is_fraud"
        ),

        gx.expectations.ExpectColumnValuesToBeInSet(
            column="is_fraud",
            value_set=[0, 1]
        ),

    ]