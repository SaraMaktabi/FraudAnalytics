# FINAL1.1 — Audit global FraudAnalytics

Audit réalisé le 9 décembre 2026. Les contrôles du jour sont légers et en lecture seule ; aucun pipeline, job Spark ou DAG n'a été relancé. Les chiffres de données proviennent des validations historiques documentées et des scripts de validation existants, **pas d'un nouveau comptage des tables**.

## Infrastructure vérifiée aujourd'hui

Les 13 services actifs sont `postgres`, `minio`, `kafka`, `kafka-connect`, `kafka-ui`, `spark-master`, `spark-worker`, `airflow-scheduler`, `airflow-webserver`, `mlflow`, `superset`, `prometheus` et `grafana` ; tous sont `running` et `healthy`. Les endpoints légers de Spark Master/Worker, Airflow, MLflow, MinIO, Kafka Connect, Prometheus, Grafana, Superset et Kafka UI ont répondu HTTP 200 avec un timeout de 5 s. Spark : **1 Worker ALIVE, 2 cœurs disponibles, 0 application active**. Airflow : **0 DAG Run et 0 tâche active**. Debezium `fraud-transactions-connector` et sa tâche sont `RUNNING`. Les quatre targets Prometheus (`kafka`, `prometheus`, `spark-master`, `spark-worker`) sont `UP`. Le dashboard Grafana JSON local comporte 10 panels et `refresh=10s`. `docker compose config --quiet` réussit.

Ces contrôles ne constituent pas une nouvelle validation des volumes Delta, des offsets Kafka, des droits ni des artefacts MinIO.

## Couverture du cahier des charges

| Exigence | Implémentation et preuve existante | Statut |
| --- | --- | --- |
| Ingestion Batch | `ingestion/batch/ingest_batch.py`, préparation `scripts/prepare_dataset.py`, tables Bronze et labels | Implémentée ; volumes validés historiquement |
| Ingestion Streaming / CDC | PostgreSQL `banking_source` → Debezium/Kafka Connect → Kafka → `ingestion/streaming/ingest_stream.py` → Bronze Delta ; connecteur RUNNING aujourd'hui | Implémentée ; état CDC confirmé aujourd'hui, offsets non relus |
| Architecture Lambda | Branches Batch 2015–2018 et Streaming 2019 ; `processing/gold/build_fact.py` réconcilie avec `unionByName` et conserve les transactions sans label | Implémentée ; réconciliation validée historiquement |
| Lakehouse Bronze/Silver/Gold | Scripts `ingestion/`, `processing/silver/`, `processing/gold/` ; checkpoints et MERGE incrémentaux ; `scripts/validate_silver.py`, `validate_gold.py` | Implémenté ; sept tables Silver et six tables analytiques Gold validées historiquement |
| Qualité Great Expectations | Suites dans `quality/great_expectations/expectations/`, `quality/validator.py`, rapports dans `s3a://silver/_quality/validation_results` | Implémentée et testée ; aucune règle réexécutée aujourd'hui |
| OLAP | `processing/gold/build_cube.py` utilise 16 `GROUPING SETS` ; cinq opérations dans `olap/queries.sql` | Implémenté ; cube historiquement validé |
| Features et MLlib | `machine_learning/features/build_features.py` (16 features), `training/train.py` (Logistic Regression, Random Forest), `select_model.py` | Implémentés ; runs MLflow existants consultés aujourd'hui |
| Évaluation finale et inférence | `evaluate_final.py`, `inference/predict.py`, `scripts/validate_ml.py` ; Test 2019 réservé à l'évaluation | Implémentées ; métriques du run final consultées aujourd'hui |
| Tracking et modèles | Quatre runs `FINISHED` dans MLflow ; modèles Spark natifs sous `s3a://mlartifacts/spark-models/{run_id}/model` | Implémentés ; URI vérifiées via MLflow aujourd'hui, objets non rechargés |
| Orchestration Airflow | `fraudanalytics_initial_load`, `fraudanalytics_incremental`, `fraudanalytics_ml`, pool Spark, smoke test | Implémentée ; validations de runs historiques ci-dessous |
| Restitution Superset | `dashboards/superset/publish_bi.py`, 4 tables et 7 vues PostgreSQL BI, export du dashboard avec 17 graphiques | Implémentée ; endpoint sain aujourd'hui, dashboard non réimporté |
| Monitoring | Prometheus 4 targets, Grafana 10 panels, tests MON5.1/MON5.2 | Implémenté ; targets UP aujourd'hui |
| Catalogue et lineage | `governance/catalog/`, `governance/lineage/` et catalogue PostgreSQL | Implémentés ; JSON locaux vérifiés aujourd'hui, SQL déjà validé auparavant |
| Sécurité et données personnelles | `governance/security/`, `governance/privacy/`, exclusion Bronze, HMAC Silver, compte MinIO pipeline, droits PostgreSQL | Mesures techniques implémentées ; politiques RGPD proposées, sans conformité juridique revendiquée |

## Résultats quantitatifs établis auparavant

| Mesure | Résultat | Source de preuve |
| --- | ---: | --- |
| Transactions Batch 2015–2018 | 5 574 282 | `scripts/validate_silver.py`, validations Bronze/Silver historiques |
| Transactions Streaming 2019 | 1 159 966 | Même validation et historique CDC |
| Transactions Silver/Gold totales | 6 734 248 | `README.md`, `scripts/validate_gold.py` |
| Labels Batch / Streaming | 3 734 869 / 777 339 | `scripts/validate_silver.py` |
| Transactions labellisées / non labellisées | 4 512 208 / 2 222 040 | `README.md`, validation Gold historique |
| Fraudes / non-fraudes confirmées | 7 798 / 4 504 410 | `README.md`, validation Gold historique |
| Dimensions date / customer / card / MCC | 1 826 / 2 000 / 6 146 / 109 | `scripts/validate_gold.py` |
| Cube OLAP | 29 234 lignes, 16 `grouping_id`, montant net 288 088 890,21 | `README.md`, validation Gold historique |
| Features ML / prédictions / alertes | 16 / 6 734 248 / 221 771 | `README.md`, `scripts/validate_ml.py` |
| PostgreSQL BI | cube 29 234, MCC 109, alertes agrégées 15, performance 1 | `README.md`, validation BI historique |
| Catalogue / colonnes / lineage | 34 / 388 / 74 | `governance/catalog/metadata_snapshot.json`, `governance/lineage/lineage.json`, publication SQL historique |

Les 74 liens de lineage se répartissent en 47 `data`, 20 `validation`, 4 `control` et 3 `execution`. Les résultats qualité Great Expectations sont persistables en PASS et FAIL ; aucun total de règles exécutées sur l'ensemble des tables n'a été recalculé aujourd'hui.

## Modèles et validations d'exécution

Les runs MLflow consultés aujourd'hui sont `eb91b26990e642ac816da4505fe2b617` (Logistic Regression), `36384c74569548959dbaa88842f4fc4b` (Random Forest), `7295d698bf8e4e0dbb10ca5620c1a0ff` (sélection) et `162368e297954e06aca40d746c04a158` (évaluation finale), tous `FINISHED`. PR-AUC de validation : **0,005484** pour Logistic Regression et **0,008881** pour Random Forest ; ROC-AUC : **0,731906** et **0,778781**. Random Forest a été retenu au seuil **0,70**. Sur Test 2019 : PR-AUC **0,006893**, ROC-AUC **0,764780**, précision **0,018561**, recall **0,047794**, F1 **0,026738** ; TP **65**, TN **772 542**, FP **3 437**, FN **1 295**. Les scores ne sont pas des probabilités calibrées.

Historique Airflow : smoke test SUCCESS (somme distribuée 499 500 et 109 lignes MCC) ; DAG incrémental `af4_2_incremental_20261205` : six tâches SUCCESS après reprise ciblée, cube version 1 ; DAG ML `af5_1_reuse_existing_20261205` : SUCCESS en 181,04 s, sans nouveau run ni commit ML. La tâche BI `publish_bi` a réussi séparément (`app-20261205235101-0006`, 217,02 s), après quoi le DAG incrémental compte sept tâches. MON5.1 a validé l'évolution des métriques Spark (`app-20261207115217-0000`) et MON5.2 celle de Kafka sur 5 000 messages temporaires. La sécurité MinIO a été vérifiée par l'application `app-20261209115817-0000` et une lecture Delta depuis Airflow par `app-20261209195559-0000` ; ces tests n'ont pas été répétés aujourd'hui.

## Reproductibilité et limites

Présents et suivis par Git : `docker-compose.yml`, sept Dockerfiles, `.env.example`, `pyproject.toml`, le script de préparation, l'export Superset ZIP et les scripts des couches. `.env` et les données restent hors Git. Les fichiers de gouvernance existent et ne sont pas ignorés, mais sont actuellement **non suivis** : ils devront être ajoutés au dépôt avant sa remise. Le JSON Grafana `monitoring/grafana/dashboards/fraudanalytics-monitoring.json` existe et contient 10 panels, mais est **ignoré par Git** (`*.json`) et non suivi : son versionnement doit être réglé pour une reproduction depuis le dépôt. Aucun fichier n'a été ajouté à Git pendant cet audit. Le README comporte une phrase obsolète sur le squelette initial et une mention obsolète de `refresh=auto`, alors que le JSON local contient `10s`.

Limites fonctionnelles : inférence ML batch, pas de scoring automatique des nouvelles transactions ; le DAG initial et le mode `full_training` ML sont validés statiquement mais pas exécutés de bout en bout ; l'arrivée de nouvelles transactions via le DAG incrémental n'a pas été démontrée. Le test ciblé `publish_bi` ne prouve pas une exécution complète du DAG à sept tâches. Monitoring sans consumer lag, ni targets directes Kafka Connect/Debezium, ni métriques fines Spark. Gouvernance : lineage statique au niveau dataset, pseudonymisation partielle, agrégats fins potentiellement réidentifiables, conservation et droits des personnes non automatisés, pas de TLS interne ni rotation de secrets achevée ; base PostgreSQL `fraudanalytics` non restreinte. Les pipelines complets n'ont pas été réexécutés après le durcissement.

**Avant la soutenance :** rendre versionnables et inclure le dashboard Grafana et les fichiers de gouvernance dans le dépôt remis ; corriger les deux mentions README obsolètes si le README est utilisé comme support de démonstration. Ce sont des points de remise et de cohérence documentaire, pas des blocages du système en fonctionnement. Les limites de production et les automatisations supplémentaires sont des améliorations futures, non indispensables à la démonstration académique. Aucune exigence technique majeure de la liste auditée n'est dépourvue d'implémentation ; la conformité juridique complète n'est pas établie.
