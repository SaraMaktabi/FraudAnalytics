"""Évaluation des modèles de détection de fraude."""

from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F


def evaluate_predictions(
    predictions,
    threshold=0.5
):

    if not 0 <= threshold <= 1:
        raise ValueError("Seuil invalide.")

    predictions = predictions.withColumn(
        "fraud_score",
        vector_to_array("probability")[1]
    )

    predictions = predictions.withColumn(
        "predicted_label",
        (
            F.col("fraud_score") >= threshold
        ).cast("int")
    )

    # ROC-AUC

    roc_evaluator = BinaryClassificationEvaluator(
        labelCol="is_fraud",
        rawPredictionCol="fraud_score",
        metricName="areaUnderROC"
    )

    roc_auc = roc_evaluator.evaluate(predictions)

    # PR-AUC

    pr_evaluator = BinaryClassificationEvaluator(
        labelCol="is_fraud",
        rawPredictionCol="fraud_score",
        metricName="areaUnderPR"
    )

    pr_auc = pr_evaluator.evaluate(predictions)

    # Matrice de confusion

    actual = F.col("is_fraud")
    predicted = F.col("predicted_label")

    counts = predictions.agg(

        F.count(
            F.when(
                (actual == 1) & (predicted == 1),
                1
            )
        ).alias("tp"),

        F.count(
            F.when(
                (actual == 0) & (predicted == 0),
                1
            )
        ).alias("tn"),

        F.count(
            F.when(
                (actual == 0) & (predicted == 1),
                1
            )
        ).alias("fp"),

        F.count(
            F.when(
                (actual == 1) & (predicted == 0),
                1
            )
        ).alias("fn"),

    ).first().asDict()

    tp = counts["tp"]
    tn = counts["tn"]
    fp = counts["fp"]
    fn = counts["fn"]

    total = tp + tn + fp + fn

    precision = (
        tp / (tp + fp)
        if tp + fp > 0 else 0.0
    )

    recall = (
        tp / (tp + fn)
        if tp + fn > 0 else 0.0
    )

    f1 = (
        2 * precision * recall
        / (precision + recall)
        if precision + recall > 0 else 0.0
    )

    accuracy = (
        (tp + tn) / total
        if total > 0 else 0.0
    )

    false_positive_rate = (
        fp / (fp + tn)
        if fp + tn > 0 else 0.0
    )

    return {
        "threshold": threshold,
        "roc_auc": float(roc_auc),
        "pr_auc": float(pr_auc),
        "precision": precision,
        "recall": recall,
        "f1": f1,
        "accuracy": accuracy,
        "false_positive_rate": false_positive_rate,
        "tp": tp,
        "tn": tn,
        "fp": fp,
        "fn": fn,
        "evaluated_transactions": total,
    }