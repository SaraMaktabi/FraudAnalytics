# Gouvernance FraudAnalytics

La gouvernance du projet relie un **registre déclaratif**, un **instantané technique**, un **catalogue SQL**, un **lineage statique**, des contrôles d'accès et une documentation de protection des données. Ce dispositif est adapté à une démonstration académique ; il ne constitue pas une conformité juridique complète.

## Catalogue

`catalog/datasets.json` décrit 34 objets : 7 Bronze, 8 Silver dont les résultats qualité, 8 Gold dont 2 tables ML, et 11 objets PostgreSQL BI. `catalog/metadata_snapshot.json` enregistre les métadonnées collectées de 34 objets et 388 colonnes. `catalog/schema.sql` définit `catalog_datasets`, `catalog_columns`, `catalog_runs` et `catalog_lineage` dans `fraudanalytics_governance`. Le rôle `governance_reader` consulte ; `governance_publisher` publie. Les volumes et versions Delta viennent du snapshot, sans scan métier complet.

## Lineage

`lineage/lineage.json` contient 74 relations : 47 `data`, 20 `validation`, 4 `control`, 3 `execution`. `lineage/lineage.md` présente le graphe. Les sources externes et artefacts techniques sont référencés sans être comptés parmi les tables Delta. Les checkpoints sont des dépendances d'exécution, jamais des sources métier. Le lineage est dérivé statiquement du code au niveau dataset ; il ne capture pas les exécutions ou les colonnes individuellement.

## Sécurité et protection

`security/minio-access.md` documente le compte pipeline MinIO ; `security/postgres-access.md` la matrice CONNECT ; `security/secrets-management.md` les variables obligatoires et la rotation préparée. `.env` et `data/` sont ignorés par Git. `privacy/data-protection.md` distingue exclusion des colonnes, pseudonymisation HMAC et agrégation BI ; `privacy/retention-policy.md` propose des durées non appliquées ; `privacy/privacy-rights.md` décrit des procédures théoriques ; `privacy/rgpd-matrix.md` sépare mesures testées et mesures seulement documentées.

## Commandes existantes

Ne lancer les commandes suivantes qu'avec les services et variables d'environnement requis, sans afficher les credentials. La collecte Delta utilise PySpark **dans Docker** ; les scripts de publication et consultation PostgreSQL n'exigent pas Spark.

```powershell
docker compose -p fraudanalytics exec -T spark-master /opt/spark/bin/spark-submit --conf spark.driver.host=spark-master /opt/project/governance/catalog/collect_metadata.py --registry /opt/project/governance/catalog/datasets.json --output /tmp/metadata_snapshot.json
# Après validation du JSON et copie contrôlée du snapshot :
.venv/Scripts/python.exe governance/catalog/publish_catalog.py
.venv/Scripts/python.exe governance/lineage/publish_lineage.py
```

`catalog/init_catalog.py` initialise la base et les rôles une seule fois de façon idempotente avec l'administrateur local. `publish_catalog.py` et `publish_lineage.py` utilisent uniquement le compte publisher. Ne pas republier un snapshot non validé. Le registre, le snapshot et le lineage actuellement publiés restent inchangés pendant GOV6.

Exemples de consultation avec `governance_reader` :

```sql
SELECT dataset_id, layer, classification, collection_status, delta_version
FROM catalog_datasets ORDER BY layer, dataset_id;

SELECT column_name, ordinal_position, data_type, is_nullable
FROM catalog_columns WHERE dataset_id = 'gold.fact_transactions'
ORDER BY ordinal_position;

-- Upstream de la table de faits, liens de données seulement.
WITH RECURSIVE upstream(node) AS (
  SELECT source_id FROM catalog_lineage
  WHERE target_id = 'gold.fact_transactions' AND relation_type = 'data'
  UNION
  SELECT l.source_id FROM catalog_lineage l
  JOIN upstream u ON l.target_id = u.node WHERE l.relation_type = 'data'
)
SELECT node FROM upstream ORDER BY node;

-- Downstream des transactions Bronze Batch.
WITH RECURSIVE downstream(node) AS (
  SELECT target_id FROM catalog_lineage
  WHERE source_id = 'bronze.transactions_batch' AND relation_type = 'data'
  UNION
  SELECT l.target_id FROM catalog_lineage l
  JOIN downstream d ON l.source_id = d.node WHERE l.relation_type = 'data'
)
SELECT node FROM downstream ORDER BY node;
```

## Démonstration en soutenance

Présenter le registre et le snapshot, interroger les quatre tables du catalogue avec le lecteur, montrer une recherche upstream/downstream et le diagramme `lineage/lineage.md`, puis expliquer la séparation des rôles et la pseudonymisation. Distinguer les preuves d'exécution des politiques proposées. Le bilan et ses limites se trouvent dans `validation-report.md`.
