"""Moteur de validation de données avec Great Expectations."""

import time

import great_expectations as gx

from pyspark.sql import DataFrame

from quality.reporting import QUALITY_PATH, persist_validation_result


class DataQualityError(Exception):
    """Erreur bloquante de qualité des données."""


class DataQualityValidator:

    def __init__(self, persist_results=False, quality_path=QUALITY_PATH):

        self.context = gx.get_context(
            mode="ephemeral"
        )

        self.data_source = (
            self.context.data_sources.add_spark(
                name="fraudanalytics_spark"
            )
        )

        self.validations = {}
        self.persist_results = persist_results
        self.quality_path = quality_path

    # ======================================================
    # Enregistrement des règles
    # ======================================================

    def register(self, name, expectations):

        if name in self.validations:
            raise ValueError(
                f"Validation déjà enregistrée : {name}"
            )

        asset = self.data_source.add_dataframe_asset(
            name=f"{name}_asset"
        )

        batch_definition = (
            asset.add_batch_definition_whole_dataframe(
                name=f"{name}_batch"
            )
        )

        suite = self.context.suites.add(
            gx.ExpectationSuite(
                name=f"{name}_suite"
            )
        )

        for expectation in expectations:
            before = len(suite.expectations)
            suite.add_expectation(expectation)

            # GE 1.3.2 returns an id-less uniqueness expectation without
            # appending it to the suite. Preserve the rule explicitly.
            if len(suite.expectations) == before:
                suite.expectations.append(expectation)

        # The explicit append above marks the suite as changed in GE 1.3.2.
        # Persist it before serializing the ValidationDefinition.
        suite.save()

        validation = gx.ValidationDefinition(
            name=f"{name}_validation",
            data=batch_definition,
            suite=suite
        )

        validation = (
            self.context.validation_definitions.add(
                validation
            )
        )

        self.validations[name] = validation

    # ======================================================
    # Exécution de la validation
    # ======================================================

    def validate(
        self,
        df: DataFrame,
        name: str,
        fail_on_error: bool = True
    ):

        if name not in self.validations:
            raise ValueError(
                f"Validation inconnue : {name}"
            )

        if df.isStreaming:
            raise ValueError(
                "Un DataFrame streaming doit être "
                "validé dans foreachBatch."
            )

        validation = self.validations[name]

        start = time.monotonic()
        result = validation.run(
            batch_parameters={"dataframe": df},
            result_format={"result_format": "BASIC",
                           "partial_unexpected_count": 0}
        )
        duration_seconds = time.monotonic() - start

        statistics = result.statistics

        print(f"\n========== QUALITÉ : {name} ==========")

        print(
            f"Règles exécutées : "
            f"{statistics['evaluated_expectations']}"
        )

        print(
            f"Règles réussies : "
            f"{statistics['successful_expectations']}"
        )

        print(
            f"Règles échouées : "
            f"{statistics['unsuccessful_expectations']}"
        )

        print(
            f"Taux de réussite : "
            f"{statistics['success_percent']:.2f}%"
        )

        print(
            f"Statut : {'PASS' if result.success else 'FAIL'}"
        )

        for check in result.results:

            if not check.success:

                config = check.expectation_config

                print(
                    f"[FAIL] {config.type} | "
                    f"colonne={config.kwargs.get('column', '-')}"
                )

        if self.persist_results:
            try:
                persist_validation_result(
                    spark=df.sparkSession,
                    name=name,
                    result=result,
                    duration_seconds=duration_seconds,
                    path=self.quality_path,
                )
            except Exception as persistence_error:
                if not result.success:
                    raise DataQualityError(
                        f"Validation échouée et persistance impossible : {name}"
                    ) from persistence_error
                raise

        if not result.success and fail_on_error:

            raise DataQualityError(
                f"Validation bloquante : {name}"
            )

        return result
