# Versions et compatibilités d’infrastructure

| Composant | Version retenue | Compatibilité / justification |
|---|---:|---|
| PostgreSQL | 16.16 | Réplication logique et support des métadonnées des services |
| MinIO Server | RELEASE.2025-10-15T17-29-55Z | Image construite localement depuis le dépôt officiel GitHub |
| MinIO Client | RELEASE.2025-08-13T08-35-41Z | Image `mc` construite localement depuis le dépôt officiel GitHub |
| Apache Kafka | 3.9.1 | Mode KRaft mono-nœud, sans ZooKeeper |
| Debezium Connect | 2.7.3.Final | Connecteur PostgreSQL compatible Kafka 3.x |
| Apache Spark / PySpark | 3.5.9 | Version cible du projet |
| Java | 17 | Runtime Spark commun aux master, worker et drivers |
| Python | 3.11 | Runtime Spark/Airflow homogène |
| Delta Lake | 3.2.0 | Ligne Delta compatible Spark 3.5 |
| Hadoop AWS | 3.3.4 | Aligné sur Hadoop embarqué Spark 3.5.x |
| PostgreSQL JDBC | 42.7.4 | Driver JDBC utilisé par Spark |
| Great Expectations | 1.3.2 | Exécuté dans l’image Spark |
| MLflow | 2.17.2 | Tracking PostgreSQL, artefacts S3 compatibles MinIO |
| Airflow | 2.10.5 Python 3.11 | LocalExecutor sans Redis |
| Superset | 4.1.1 | Métadonnées PostgreSQL |
| Prometheus | 3.15.1 | Scrape Spark et exporter JMX Kafka |
| Grafana | 12.0.2 | Datasource Prometheus provisionnée |

Les tags ont été choisis explicitement après vérification de leur disponibilité. MinIO ne doit plus être référencé via `minio/minio` ou `minio/mc` : les images locales sont construites depuis des tags Git officiels et reproductibles. Les images et dépendances doivent être revalidées avant une mise à jour de version. Les images ne sont pas téléchargées par la validation statique.

## Décisions

- PostgreSQL est unique mais possède des bases séparées : `fraudanalytics`, `mlflow`, `airflow` et `superset`.
- Kafka est mono-nœud pour les ressources disponibles ; la réplication est donc fixée à 1 localement.
- Le monitoring Kafka repose sur JMX Prometheus Java Agent intégré à une image Kafka dérivée ; aucun service exporter séparé n’est ajouté.
- Spark expose ses métriques Prometheus via `metrics.properties`.
