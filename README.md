# FraudAnalytics

Projet académique Big Data de détection de fraude bancaire en batch et en temps réel, réalisé par trois étudiants.

## Objectif

Construire une plateforme analytique suivant une architecture Lambda : le batch layer traite les données historiques, le speed layer traite les événements en temps réel et la couche Gold réconcilie les résultats pour les usages analytiques et métier.

Résultat validé : **6 734 248 transactions** (5 574 282 Batch et 1 159 966 Streaming), **7 798 fraudes confirmées** parmi 4 512 208 transactions labellisées, et **221 771 alertes ML** sur l'inférence Batch historique. Une alerte est une prédiction du modèle ; elle ne constitue pas une fraude confirmée.

## Architecture mise en œuvre

- **Sources et CDC** : PostgreSQL, Debezium et Kafka Connect.
- **Streaming** : Apache Kafka.
- **Traitements** : PySpark et Spark Structured Streaming.
- **Stockage** : MinIO avec Delta Lake et médaillon Bronze/Silver/Gold.
- **Qualité** : Great Expectations.
- **Analytique** : Spark SQL et cubes OLAP.
- **Machine Learning** : Spark MLlib, avec suivi MLflow.
- **Orchestration et exposition** : Airflow et Superset.
- **Observabilité** : Prometheus et Grafana.
- **Infrastructure** : Docker Compose.

## Données sources

Les fichiers `transactions.csv`, `cards_data.csv`, `users_data.csv`, `mcc_codes.json` et `train_fraud_labels.json` sont attendus localement mais sont exclus du contrôle de version. Aucune donnée bancaire réelle ou sensible ne doit être commitée.

## Préparation du dataset pour l’EDA

Pour limiter la consommation mémoire et disque, exécuter `python scripts/prepare_dataset.py`. Le script traite `transactions.csv` (ou `transactions_data.csv` selon le nom local) par chunks de 100 000 lignes et conserve les transactions datées du 01/01/2015 ou après. Il produit `data/prepared/transactions.csv` et les labels correspondants dans `data/prepared/train_fraud_labels.json`, sans modifier les originaux, supprimer les transactions non labellisées ni filtrer les montants négatifs. Les notebooks EDA doivent pointer vers ces deux sorties. Les transactions 2015–2018 sont réservées au batch et celles de 2019 au streaming.

## Prérequis et installation

- Docker Desktop et Docker Compose pour les services. Java, Spark et PySpark restent conteneurisés.
- Python 3.11+ et l'environnement Python du projet pour la préparation locale des données et les outils de gouvernance.
- Sources sous `data/raw/`, hors Git. Copier `.env.example` vers `.env` seulement lors d'une installation neuve et renseigner les variables obligatoires.
- Vérifier `docker compose config --quiet`, puis démarrer les profils nécessaires selon **Démarrage progressif**.

Exécuter `python scripts/prepare_dataset.py` avant l'ingestion : les transactions à partir de 2015 et leurs labels sont préparés sans modifier les sources. Batch couvre 2015–2018 et le parcours Streaming 2019. Sur une installation vierge, initialiser PostgreSQL et les comptes techniques, préparer MinIO, Debezium/Kafka et les événements Streaming avant les constructions Gold. Les DAGs ne lancent pas le simulateur bancaire.

Spark Standalone utilise `spark://spark-master:7077` ; Airflow soumet en mode client. L'ingestion CDC peut être continue, tandis que l'inférence ML actuelle est Batch.

## Infrastructure Docker complète

Le calcul Spark s’exécute exclusivement dans Docker, sans installation locale de Java, Spark ou PySpark. JupyterLab n’est pas utilisé. Les profils disponibles sont `compute`, `storage`, `ingestion`, `mlops`, `bi` et `monitoring`.

Les versions et compatibilités sont documentées dans `docs/infrastructure-versions.md`. PostgreSQL utilise des bases séparées pour FraudAnalytics, MLflow, Airflow et Superset. Kafka fonctionne en KRaft mono-nœud ; Airflow utilise LocalExecutor sans Redis.

Le cache Ivy des dépendances Java Spark est conservé dans le volume Docker nommé `spark_ivy_cache`, monté sur `/root/.ivy2` par le Master et le Worker. Spark utilise le dépôt Maven officiel `repo.maven.apache.org` afin d'éviter de retélécharger les JARs après une recréation des conteneurs.

### Couche Silver finalisée

La couche Silver contient les référentiels nettoyés et pseudonymisés (`mcc`, `users`, `cards`), les transactions historiques (`transactions_batch`), les transactions 2019 (`transactions_stream`) et les labels (`labels_batch`, `labels_stream`). Les identifiants clients et cartes sont pseudonymisés par HMAC-SHA256 avec séparation de domaine ; la clé reste dans `.env` et n'est jamais persistée dans les tables.

Les traitements Silver sont validés par Great Expectations 1.3.2. Les résultats PASS et FAIL peuvent être persistés dans `s3a://silver/_quality/validation_results` avec leur durée, leur statut et les règles échouées, sans données métier individuelles. La persistance est désactivée par défaut dans les tests et activée par les jobs Silver.

Commandes principales :

```powershell
docker compose exec -T spark-master /opt/spark/bin/spark-submit --conf spark.driver.host=spark-master /opt/project/scripts/validate_silver.py
docker compose exec -T spark-master /opt/spark/bin/spark-submit --conf spark.driver.host=spark-master /opt/project/processing/silver/process_references.py
docker compose exec -T spark-master /opt/spark/bin/spark-submit --conf spark.driver.host=spark-master /opt/project/processing/silver/process_batch.py
docker compose exec -T spark-master /opt/spark/bin/spark-submit --conf spark.driver.host=spark-master /opt/project/processing/silver/process_stream.py --mode available
docker compose exec -T spark-master /opt/spark/bin/spark-submit --conf spark.driver.host=spark-master /opt/project/processing/silver/process_labels.py --branch all
```

Le streaming Silver utilise un checkpoint distinct et un MERGE idempotent avec insertion uniquement ; un conflit de valeurs métier bloque l'écriture. Les résultats finaux validés sont : 6 734 248 transactions, 4 512 208 labels, 7 798 fraudes et 4 504 410 non-fraudes. Les transactions sans label représentent 2 222 040 lignes.

### Couche Gold finalisée

Gold suit un modèle dimensionnel en étoile. `fact_transactions` est à la granularité d'une transaction bancaire unique, identifiée par `transaction_id`, et conserve le montant signé, la date, les références pseudonymisées, l'origine batch/streaming et le statut de fraude éventuellement NULL.

Les dimensions sont : `dim_date` (calendrier 2015–2019 et clés temporelles), `dim_customer` (clients pseudonymisés), `dim_card` (cartes pseudonymisées et propriétaire) et `dim_mcc` (référentiel marchand). La réconciliation Lambda assemble les branches `transactions_batch` et `transactions_stream` par `unionByName`, sans supprimer les transactions non labellisées.

L'alimentation incrémentale de `fact_transactions` utilise un MERGE Delta idempotent. Les transactions déjà présentes ne sont pas réécrites ; une seule transition de label NULL vers 0 ou 1 est autorisée. Les conflits de valeurs métier ou entre labels connus bloquent le traitement. `update_labels.py` traite les labels tardifs sans jamais insérer de transaction à partir d'un label seul. Le checkpoint Gold Streaming est `s3a://gold/_checkpoints/transactions_stream`.

Le cube `cube_fraud` est construit avec Spark SQL et 16 `GROUPING SETS`, couvrant les niveaux global, annuel, trimestriel et mensuel, combinés aux regroupements métier. Les démonstrations OLAP disponibles dans `olap/queries.sql` sont le Roll-up, le Drill-down, le Slice, le Dice et le Pivot. Le cube peut être reconstruit périodiquement après une actualisation Gold des transactions ou des labels ; il n'est pas reconstruit lors d'un rejeu idempotent sans changement métier.

Les KPI métier sont définis ainsi : `total_transactions` compte toutes les transactions, `total_amount` conserve la somme décimale signée, `labeled_transactions` compte les labels 0/1, `fraud_count` compte les labels 1, `non_fraud_count` les labels 0, `unknown_count` les transactions sans label et `fraud_rate_pct` mesure les fraudes uniquement parmi les transactions labellisées. Les KPI Gold validés sont 6 734 248 transactions, 288088890.21 de montant net, 4 512 208 transactions labellisées, 7 798 fraudes, 4 504 410 non-fraudes et 2 222 040 sans label.

Validation légère Gold :

```powershell
docker compose exec -T spark-master /opt/spark/bin/spark-submit --conf spark.driver.host=spark-master /opt/project/scripts/validate_gold.py
```

La validation vérifie les six tables Delta, leurs volumétrie, le partitionnement de `fact_transactions`, les KPI globaux du cube et la lisibilité du checkpoint sans refaire les contrôles exhaustifs déjà validés dans Silver et Gold.

Précautions Data Leakage : les labels relatifs à 2019 sont réservés à l'évaluation finale et ne doivent pas être utilisés pour entraîner ou calibrer un modèle avant cette évaluation. Les attributs clients et cartes sont des référentiels pouvant représenter un instantané postérieur aux transactions ; leur usage doit être documenté et, si nécessaire, limité à l'information disponible à la date de la transaction.

MinIO Server et MinIO Client sont construits localement depuis des tags précis des dépôts GitHub officiels, car les références Docker Hub `minio/minio` et `minio/mc` ne sont plus utilisées. Le service `minio-init` conserve la création idempotente des buckets `bronze`, `silver`, `gold` et `mlartifacts`. L’endpoint S3 reste `http://minio:9000`, compatible avec Spark S3A, Delta Lake et MLflow.

### Démarrage progressif

```powershell
Copy-Item .env.example .env
# Renseigner les variables obligatoires dans .env avant le démarrage.
docker compose --profile storage --profile compute up -d --build
docker compose --profile storage --profile ingestion up -d
docker compose --profile storage --profile compute --profile mlops up -d
docker compose --profile storage --profile bi up -d
docker compose --profile monitoring up -d
```

Pour une initialisation neuve, l'ordre est : préparer le dataset ; initialiser les bases et rôles PostgreSQL, les buckets et comptes MinIO ; préparer la source bancaire, Kafka et Debezium ; ingérer les référentiels et transactions/labels Batch puis les événements Streaming disponibles en Bronze ; traiter référentiels, transactions et labels en Silver avec Great Expectations ; construire les dimensions, la table de faits et le cube Gold ; construire les features et entraîner/évaluer les modèles selon la séparation temporelle ; générer les prédictions Batch ; publier les agrégats BI. Le DAG `fraudanalytics_initial_load` reste validé statiquement et requiert un environnement vierge et des événements Streaming préexistants. Les trois DAGs Airflow et leurs modes sont détaillés ci-dessous ; ils ne remplacent pas les initialisations manuelles.

Interfaces locales (`127.0.0.1`) : PostgreSQL `5432`, Spark Master `8080`, Spark Worker `8081`, Kafka Connect `8083`, Kafka UI `8090`, MLflow `5000`, Airflow `8088`, Superset `8089`, Prometheus `9090`, Grafana `3000`, MinIO API `9000` et console `9001`. Les ports variables peuvent être adaptés dans `.env`.

### Vérification et arrêt

```powershell
docker compose --profile storage --profile compute ps
docker compose --profile storage --profile compute logs --tail=100 spark-master spark-worker
.\tests\smoke\check_services.ps1
docker compose --profile storage --profile compute --profile ingestion --profile mlops --profile bi --profile monitoring stop
docker compose --profile storage --profile compute --profile ingestion --profile mlops --profile bi --profile monitoring down
```

`data/` est toujours monté en lecture seule. Les volumes nommés persistent après `down`. La validation statique Compose a été effectuée ; les healthchecks et smoke tests réels restent à exécuter après démarrage progressif des profils.

### Orchestration Airflow

Airflow utilise `LocalExecutor` et exécute les applications Spark en mode client via `SparkSubmitOperator`. Le scheduler est le point d'orchestration et héberge le Driver ; `spark-master` reçoit l'application et `spark-worker` exécute les tâches distribuées. La connexion `spark_default` résout le Master en `spark://spark-master:7077`, avec `spark.driver.host=airflow-scheduler` et `spark.driver.bindAddress=0.0.0.0`.

Toutes les applications Spark métier utilisent le pool `fraudanalytics_spark` limité à un slot afin d'éviter la concurrence sur le Worker. `airflow-init` crée ce pool de façon idempotente, initialise la base de métadonnées et réapplique les permissions des volumes de logs et du cache Ivy pour UID 50000, groupe root. Les logs sont partagés via `airflow_logs` et Ivy via `spark_ivy_cache`.

Les DAGs métier sont manuels (`schedule=None`, `catchup=False`, `max_active_runs=1`, aucun retry) :

```text
fraudanalytics_initial_load
  safety_gate -> Bronze -> Silver -> Dimensions -> Fact -> Cube -> validations
  + préconditions Kafka/Debezium et branches Streaming disponibles

fraudanalytics_incremental
  Bronze Streaming -> Silver Streaming -> Gold MERGE -> labels tardifs -> cube

fraudanalytics_ml
  select_ml_mode
    reuse_existing -> résolution des références -> validation ML
    full_training -> features -> deux entraînements -> sélection -> évaluation
                    -> prédictions distinctes -> validation
```

`fraudanalytics_initial_load` exige un environnement vierge : les tables cibles et checkpoints existants bloquent le safety gate. Les sources CSV, Kafka Connect/Debezium et des événements Kafka disponibles sont des préconditions externes ; le simulateur n'est jamais lancé automatiquement. Le DAG incrémental conserve les checkpoints et les MERGE idempotents ; il ne reconstruit pas les features ni les prédictions ML.

Le DAG ML démarre en `reuse_existing`. Il valide les quatre références MLflow et les destinations `gold/ml_features` et `gold/fraud_predictions`, sans entraînement ni écriture. Le mode `full_training` exige une configuration explicite `{"mode":"full_training","confirmation":"I_UNDERSTAND_FULL_TRAINING"}` et écrit les nouvelles features/prédictions dans des chemins distincts dérivés du Run ID Airflow. Les Run IDs produits sont marqués par un identifiant de corrélation dérivé du DAG Run, résolus par une tâche Python et transmis aux tâches Spark par XCom ; aucun « dernier run » n'est sélectionné.

Déclenchement manuel :

```powershell
docker compose exec -T airflow-scheduler airflow dags trigger fraudanalytics_incremental --run-id <run_id>
docker compose exec -T airflow-scheduler airflow dags trigger fraudanalytics_ml --run-id <run_id> --conf '{"mode":"reuse_existing"}'
```

Pour une reprise, conserver le DAG Run existant et utiliser Airflow **Clear Task Instances** uniquement sur les tâches échouées, après vérification de l'idempotence, des checkpoints et des commits Delta. Ne jamais marquer manuellement une tâche comme réussie et ne pas créer un nouveau Run pour une reprise ciblée.

Résultats réellement obtenus :

- Smoke test Airflow/Spark : SUCCESS, calcul distribué `499500`, lecture de `dim_mcc` : 109 lignes.
- DAG incrémental `af4_2_incremental_20261205` : six tâches SUCCESS après reprise ciblée, aucun doublon selon les contrôles disponibles, aucun label actualisé, cube Delta version 1 avec 29 234 lignes et 6 734 248 transactions.
- DAG ML `af5_1_reuse_existing_20261205` : SUCCESS en 181,04 secondes, branche `full_training` ignorée, XCom validés, 6 734 248 prédictions, 221 771 alertes, aucun nouveau run MLflow et aucun nouveau commit Delta.

Limites actuelles : le DAG initial a été validé statiquement mais n'a pas été exécuté sur un environnement vierge ; `full_training` est également validé statiquement uniquement. L'arrivée de nouvelles transactions n'a pas été démontrée via le DAG incrémental. Les DAGs sont déclenchés manuellement, l'inférence ML reste batch et les corrections de permissions devront être reconfirmées lors d'une future recréation des services.

## Restitution Superset et Serving BI

La restitution suit le chemin `Gold Delta Lake -> Spark JDBC -> PostgreSQL -> Superset`. Spark publie uniquement des agrégats dans `fraudanalytics_bi`; Superset utilise un compte PostgreSQL en lecture seule. Aucune transaction, carte, client ou prédiction individuelle n'est exposée.

Les quatre tables physiques sont `bi_cube_fraud` (cube OLAP et métriques additives), `bi_dim_mcc` (codes MCC), `bi_ml_alerts` (alertes agrégées par année, contexte et statut du label) et `bi_model_performance` (métriques du test 2019). Les sept vues sont `v_kpi_global`, `v_kpi_annual`, `v_kpi_monthly`, `v_payment_method`, `v_mcc`, `v_label_coverage` et `v_fraud_analysis`. Les niveaux OLAP sont filtrés par `grouping_id`; les taux sont recalculés à partir des compteurs afin d'éviter le double comptage.

Initialisation et publication :

```powershell
docker compose exec -T spark-master python /opt/project/dashboards/superset/init_bi.py
docker compose exec -T spark-master /opt/spark/bin/spark-submit --conf spark.driver.host=spark-master /opt/project/dashboards/superset/publish_bi.py --final-run-id 162368e297954e06aca40d746c04a158
```

`publish_bi` utilise des tables de staging puis une promotion transactionnelle `DELETE`/`INSERT` avec listes explicites de colonnes. Les tables finales ne sont ni renommées ni supprimées; les vues et droits sont conservés, et les staging sont supprimés uniquement après succès. La tâche est intégrée après `rebuild_gold_cube` dans le DAG incrémental.

L'export vérifié est [`dashboard_export_20261206T000009.zip`](dashboards/superset/exports/dashboard_export_20261206T000009.zip). Il contient le dashboard `FraudAnalytics Banking Intelligence`, 17 graphiques, les datasets associés, la référence à la connexion PostgreSQL BI et trois filtres : `Mode de paiement`, `Année` et `Catégorie marchand`. L'import manuel se fait depuis **Settings > Import Dashboards** dans Superset; la connexion doit utiliser la base `fraudanalytics_bi` et le compte de lecture seule. Le ZIP ne contient aucun mot de passe, token ou secret détecté.

Les 17 graphiques couvrent les KPI globaux, le montant net, les fraudes, la couverture et le taux de fraude, les évolutions annuelle/mensuelle, les modes de paiement, les catégories MCC, les labels, la composition et l'évolution des alertes, ainsi que les performances du modèle.

Résultats réels : cube `29 234` lignes, MCC `109`, agrégats ML `15`, performance modèle `1`, transactions `6 734 248`, fraudes `7 798`, alertes `221 771`. La publication Airflow ciblée est SUCCESS, avec Spark Application ID `app-20261205235101-0006`, durée Spark `217,02 s`, aucun staging résiduel et aucun OOMKilled.

Limites : les prédictions correspondent à la dernière inférence Batch validée; les nouvelles transactions Gold ne sont pas automatiquement scorées. Le DAG incrémental à sept tâches n'a pas été exécuté intégralement, mais `publish_bi` a été validé séparément. Les métriques de performance concernent uniquement le test 2019.

## Structure

## Monitoring Prometheus et Grafana

Prometheus collecte les métriques exposées par Prometheus lui-même, Spark Master, Spark Worker et Kafka. Grafana interroge Prometheus via la datasource provisionnée `http://prometheus:9090`.

Interfaces locales : Prometheus [`http://127.0.0.1:9090`](http://127.0.0.1:9090) et Grafana [`http://127.0.0.1:3000`](http://127.0.0.1:3000). Le scrape interval Prometheus est de 15 secondes et le dashboard JSON définit `refresh: "10s"` et une période de 15 minutes.

Les quatre targets configurées sont : `prometheus:9090`, `spark-master:8080/metrics/master/prometheus/`, `spark-worker:8081/metrics/prometheus/` et `kafka:9404`. Les tests MON5.1 et MON5.2 ont confirmé que ces targets étaient disponibles et que leurs métriques évoluaient pendant une activité Spark et Kafka réelle.

Le dashboard `monitoring/grafana/dashboards/fraudanalytics-monitoring.json` contient dix panels :

1. disponibilité des services (`up`) ;
2. workers Spark actifs ;
3. partitions Kafka ;
4. partitions Kafka sous-répliquées ;
5. mémoire allouée Spark ;
6. utilisation des cœurs Spark ;
7. executors Spark actifs ;
8. messages entrants Kafka ;
9. débits Kafka entrant et sortant ;
10. utilisation de la mémoire Heap JVM Kafka.

Les trois compteurs Kafka JMX `messagesinpersec`, `bytesinpersec` et `bytesoutpersec` exposent l'attribut cumulatif `Count`. Les panels utilisent donc :

```promql
rate(kafka_server_brokertopicmetrics_messagesinpersec{job="kafka"}[1m])
rate(kafka_server_brokertopicmetrics_bytesinpersec{job="kafka"}[1m])
rate(kafka_server_brokertopicmetrics_bytesoutpersec{job="kafka"}[1m])
```

La mémoire Heap Kafka est calculée avec un dénominateur valide :

```promql
100 * jvm_memory_used_bytes{job="kafka", area="heap"}
  / jvm_memory_max_bytes{job="kafka", area="heap"}
```

Réimportation manuelle : ouvrir Grafana, choisir **Dashboards > Import**, charger `monitoring/grafana/dashboards/fraudanalytics-monitoring.json`, sélectionner la datasource Prometheus puis importer. Le dashboard n'est pas provisionné automatiquement ; l'UID Prometheus utilisé dans le JSON doit être vérifié avec la datasource Grafana existante avant import.

Résultats réels : MON5.1 est PASS en 71 secondes avec l'application `app-20261207115217-0000`, les cœurs `0 -> 2 -> 0`, la mémoire allouée `0 -> 1024 -> 0 MiB`, deux executors pendant l'exécution et un worker actif. MON5.2 est PASS en 106 secondes : 5 000 messages synthétiques produits et consommés sur un topic temporaire ensuite supprimé, avec activité Kafka entrante et sortante détectée par Prometheus.

Limites connues : aucun consumer lag n'est exposé ; Kafka Connect et Debezium ne disposent pas de targets dédiées ; les stages et tâches Spark ne sont pas détaillés ; les métriques Spark représentent les ressources allouées et non la consommation physique CPU/RAM ; les débits Kafka sont globaux et non spécifiques au topic bancaire ; l'export JSON est réimportable manuellement mais n'est pas provisionné automatiquement.

Les dossiers sont séparés par responsabilité : infrastructure, ingestion, traitements médaillon, qualité, OLAP, machine learning, orchestration, dashboards, monitoring, gouvernance, tests et documentation. Les répertoires sont initialisés avec `.gitkeep` jusqu’à l’implémentation des composants.





## Machine Learning

Le vecteur ML utilise exactement 16 features comportementales : `amount_feature`, `amount_abs`, `transaction_hour`, `transaction_day_of_week`, `is_weekend`, `is_night`, `client_txn_count_before`, `client_amount_sum_before`, `client_avg_amount_before`, `client_txn_count_24h`, `card_txn_count_24h`, `merchant_txn_count_before`, `merchant_amount_sum_before`, `merchant_avg_amount_before`, `mcc_txn_count_24h` et `errors_present`.

Les historiques sont calculés sur toutes les transactions, y compris celles sans label, avec uniquement les événements strictement antérieurs. Les transactions de même timestamp sont exclues de leur propre historique et `is_fraud` n'est jamais utilisé pour construire les features. Les identifiants et métadonnées restent disponibles pour la traçabilité mais ne sont pas inclus dans le vecteur ML.

La séparation temporelle est fixe : Train 2015–2017, Validation 2018 et Test 2019. Les lignes sans label sont exclues de l'apprentissage supervisé mais conservées pour l'inférence. Les poids de classes sont calculés exclusivement sur Train, sans SMOTE ni autre rééquilibrage par échantillonnage.

Deux modèles ont été entraînés avec le même protocole : Logistic Regression (`maxIter=30`, `regParam=0.01`, `elasticNetParam=0.0`, `standardization=true`) et Random Forest (`numTrees=20`, `maxDepth=5`, `maxBins=32`, `minInstancesPerNode=10`, `featureSubsetStrategy=sqrt`, `impurity=gini`, `subsamplingRate=1.0`, `seed=42`). La comparaison de validation a retenu Random Forest et le seuil 0.70 selon la PR-AUC puis le meilleur F1 parmi les seuils testés.

Les runs sont suivis dans MLflow, tandis que les `PipelineModel` Spark sont sauvegardés nativement dans MinIO sous `s3a://mlartifacts/spark-models/{run_id}/model`. Ce découplage évite les incompatibilités de publication MLflow Spark et conserve un format directement rechargeable par Spark. Les features sont lues à la version Delta 0.

L'inférence batch écrit `s3a://gold/fraud_predictions`, partitionné par `year`, conserve les labels NULL et produit 221771 alertes au seuil 0.70. La matrice Test 2019 est TP=65, TN=772542, FP=3437 et FN=1295. Les scores sont des sorties de classification utilisées pour la décision et ne sont pas des probabilités calibrées. Le pipeline actuel est batch, non temps réel.

Validation légère finale, en lecture seule et dans une seule application Spark :

```powershell
docker compose exec -T spark-master /opt/spark/bin/spark-submit --conf spark.driver.host=spark-master /opt/project/scripts/validate_ml.py
```

Cette validation vérifie les deux tables Delta, les volumes, les labels, les scores, le seuil, les métadonnées, le partitionnement, les runs MLflow et la présence des modèles natifs dans MinIO, sans réentraîner ni recalculer les prédictions.

## Documentation et reproductibilité

- [Audit final et limites](docs/final-validation.md), [versions d'infrastructure](docs/infrastructure-versions.md) et [runbooks](docs/runbooks/README.md).
- [Architecture et accès BI](dashboards/superset/views.sql) ; export [Superset](dashboards/superset/exports/dashboard_export_20261206T000009.zip) à importer manuellement après création de la connexion PostgreSQL BI en lecture seule.
- [Features et protocole ML](machine_learning/features/build_features.py), [entraînement](machine_learning/training/train.py) et [validation ML](scripts/validate_ml.py).
- [Dashboard Grafana](monitoring/grafana/dashboards/fraudanalytics-monitoring.json) à importer manuellement avec la datasource Prometheus ; [configuration Prometheus](monitoring/prometheus/prometheus.yml).
- [Gouvernance](governance/README.md) : [catalogue](governance/catalog/datasets.json), [lineage](governance/lineage/lineage.md), [sécurité](governance/security/secrets-management.md) et [protection des données](governance/privacy/data-protection.md).

La reproduction sur une installation vierge exige les sources hors Git, les secrets locaux, les comptes techniques MinIO et PostgreSQL, les initialisations BI/gouvernance, la source CDC et les événements 2019. Le dashboard Superset s'importe depuis son ZIP ; le dashboard Grafana s'importe depuis son JSON. Les métriques de performance du modèle concernent le test 2019 uniquement. Les documents de protection des données décrivent des mesures techniques et des politiques proposées, sans revendiquer une conformité RGPD complète.
