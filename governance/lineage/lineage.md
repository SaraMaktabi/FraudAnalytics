# Data Lineage FraudAnalytics

Ce graphe décrit les dépendances **au niveau dataset**, vérifiées statiquement dans les scripts. Il ne capture ni les exécutions réelles, ni le lineage des colonnes.

```mermaid
flowchart LR
  CSV[CSV/JSON préparés] --> B[Bronze Batch]
  PG[PostgreSQL bancaire] --> K[Kafka CDC] --> BS[Bronze Streaming]
  B --> S[Silver]
  BS --> S
  S --> Q[Résultats Great Expectations]
  S --> D[Dimensions Gold]
  S --> F[Table de faits Gold]
  D -. contrôle référentiel .-> F
  F --> C[Cube OLAP] --> BI[PostgreSQL BI et vues]
  F --> M[Features ML] --> A[Modèles Spark natifs]
  M --> P[Prédictions] --> BI
  A --> P
  ML[Runs MLflow] --> P
  ML --> BI
```

Les liens `data` alimentent une sortie ; `validation` documente les contrôles qualité et référentiels ; `control` marque les sélections et paramètres qui gouvernent une sortie ; `execution` relie les flux à leurs checkpoints. Un checkpoint ne fournit jamais de donnée métier. La pseudonymisation intervient entre Bronze et Silver. La table de faits réconcilie Batch et Streaming ; le cube agrège la table de faits. Les vues BI lisent les tables physiques, avec les `grouping_id` qui empêchent le double comptage.

Deux références MLflow (`external.mlflow.selection_run` et `external.mlflow.final_evaluation_run`) sont déclarées localement dans le graphe, car le registre GOV2.1 ne leur attribue pas d'identifiant. Elles correspondent aux lectures effectives dans `predict.py`, `evaluate_final.py` et `publish_bi.py`. `catalog_lineage` peut les stocker via `source_id`/`target_id`, sans clé étrangère vers `catalog_datasets`. Le schéma SQL actuel ne stocke ni `transformation` ni `producer_script` : ces preuves restent dans `lineage.json`.

Exemple upstream : à partir de `bi.v_mcc`, remonter vers `bi.bi_cube_fraud` et `bi.bi_dim_mcc`, puis vers `gold.cube_fraud`, `gold.dim_mcc` et leurs sources. Exemple downstream : depuis `bronze.transactions_stream`, identifier les traitements Silver, Gold, ML et BI concernés. Les fonctions `traverse(..., direction="upstream")` et `traverse(..., direction="downstream")` effectuent cette recherche transitive sur les liens `data` ; les autres types peuvent être inclus explicitement.
