"""Préparation des données pour Spark MLlib."""

from pyspark.ml import Pipeline

from pyspark.ml.feature import (
    StringIndexer,
    OneHotEncoder,
    VectorAssembler,
)

from pyspark.sql import functions as F

from machine_learning.features.build_features import (
    FEATURE_COLUMNS,
)


FEATURES_PATH = "s3a://gold/ml_features"

CANDIDATE_CATEGORICAL_COLUMNS = [
    "use_chip",
    "mcc",
]

# Les colonnes candidates ne sont pas présentes dans Gold/ml_features : les
# 16 features persistées sont toutes numériques. La liste reste dérivable pour
# permettre les tests et les extensions futures sans ajuster l'encodeur sur
# Validation ou Test.
CATEGORICAL_COLUMNS = [
    column for column in FEATURE_COLUMNS
    if column in CANDIDATE_CATEGORICAL_COLUMNS
]

NUMERIC_COLUMNS = [
    column
    for column in FEATURE_COLUMNS
    if column not in CATEGORICAL_COLUMNS
]


# ==========================================================
# 1. Chargement des données
# ==========================================================

def load_features(spark):

    return (
        spark.read
        .format("delta")
        .load(FEATURES_PATH)
    )


# ==========================================================
# 2. Séparation temporelle
# ==========================================================

def temporal_split(df):

    labeled = df.filter(
        F.col("is_fraud").isin([0, 1])
    )

    train = labeled.filter(
        F.col("year").between(2015, 2017)
    )

    validation = labeled.filter(
        F.col("year") == 2018
    )

    test = labeled.filter(
        F.col("year") == 2019
    )

    return train, validation, test


# ==========================================================
# 3. Conversion des types numériques
# ==========================================================

def cast_numeric_features(df):

    for column in NUMERIC_COLUMNS:

        if column not in df.columns:
            continue

        df = df.withColumn(
            column,
            F.col(column).cast("double")
        )

    if "is_fraud" in df.columns:

        df = df.withColumn(
            "is_fraud",
            F.col("is_fraud").cast("double")
        )

    return df


# ==========================================================
# 4. Pondération des classes
# ==========================================================

def add_class_weights(train):

    counts = {
        int(row["is_fraud"]): row["count"]

        for row in (
            train
            .groupBy("is_fraud")
            .count()
            .collect()
        )
    }

    if set(counts) != {0, 1}:

        raise ValueError(
            "Les deux classes doivent être présentes."
        )

    total = counts[0] + counts[1]

    weights = {
        0: total / (2 * counts[0]),
        1: total / (2 * counts[1]),
    }

    weighted = train.withColumn(

        "class_weight",

        F.when(
            F.col("is_fraud") == 1,
            F.lit(weights[1])
        ).otherwise(F.lit(weights[0]))
    )

    return weighted, weights


# ==========================================================
# 5. Pipeline de prétraitement
# ==========================================================

def build_preprocessing_pipeline(
    categorical_columns=None,
    numeric_columns=None,
):

    categorical_columns = (
        CATEGORICAL_COLUMNS
        if categorical_columns is None
        else list(categorical_columns)
    )
    numeric_columns = (
        NUMERIC_COLUMNS
        if numeric_columns is None
        else list(numeric_columns)
    )

    indexed_columns = [
        f"{column}_index"
        for column in categorical_columns
    ]

    encoded_columns = [
        f"{column}_encoded"
        for column in categorical_columns
    ]

    indexers = [

        StringIndexer(
            inputCol=column,
            outputCol=f"{column}_index",
            handleInvalid="keep"
        )

        for column in categorical_columns
    ]

    stages = indexers

    if categorical_columns:
        encoder = OneHotEncoder(
            inputCols=indexed_columns,
            outputCols=encoded_columns,
            handleInvalid="keep",
            dropLast=False
        )
        stages.append(encoder)

    assembler = VectorAssembler(
        inputCols=numeric_columns + encoded_columns,
        outputCol="features",
        handleInvalid="error"
    )

    return Pipeline(
        stages=stages + [assembler]
    )
