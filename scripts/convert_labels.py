import csv
import ijson
from collections import Counter
from pathlib import Path

source = Path("data/prepared/train_fraud_labels.json")
output = Path("data/prepared/train_fraud_labels.csv")

counts = Counter()

with source.open("rb") as input_file, \
     output.open("w", newline="", encoding="utf-8") as output_file:

    writer = csv.writer(output_file)
    writer.writerow(["transaction_id", "is_fraud"])

    for transaction_id, label in ijson.kvitems(input_file, "target"):
        if label not in ("Yes", "No"):
            raise ValueError(f"Label invalide : {label}")

        is_fraud = 1 if label == "Yes" else 0

        writer.writerow([transaction_id, is_fraud])
        counts[label] += 1

print(f"Total : {sum(counts.values()):,}")
print(f"Fraudes : {counts['Yes']:,}")
print(f"Non-fraudes : {counts['No']:,}")