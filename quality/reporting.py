"""Persistance des résultats Great Expectations."""

import uuid

from datetime import datetime, timezone


QUALITY_PATH = (
    "s3a://silver/_quality/validation_results"
)

REPORT_SCHEMA = """
    validation_id string,
    validation_name string,
    validated_at timestamp,
    evaluated_expectations int,
    successful_expectations int,
    unsuccessful_expectations int,
    success_percent double,
    success boolean,
    failed_rules array<string>,
    duration_seconds double
"""


def persist_validation_result(
    spark,
    name,
    result,
    duration_seconds,
    path=QUALITY_PATH
):

    stats = result.statistics

    failed_rules = [
        (
            f"{check.expectation_config.type}:"
            f"{check.expectation_config.kwargs.get('column', '-')}"
        )
        for check in result.results
        if not check.success
    ]

    record = (
        str(uuid.uuid4()),
        name,
        datetime.now(timezone.utc),
        int(stats["evaluated_expectations"]),
        int(stats["successful_expectations"]),
        int(stats["unsuccessful_expectations"]),
        float(stats["success_percent"] or 0),
        bool(result.success),
        failed_rules,
        float(duration_seconds),
    )

    report = spark.createDataFrame(
        [record],
        schema=REPORT_SCHEMA
    )

    (
        report.write
        .format("delta")
        .mode("append")
        .save(path)
    )