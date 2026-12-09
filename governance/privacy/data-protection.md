# Protection des données FraudAnalytics

Finalité académique : étudier la détection de fraude sur des transactions bancaires historiques et simulées. Aucune base légale ou conformité juridique complète n'est établie ici.

| Couche | Données personnelles et financières | Protection prouvée |
| --- | --- | --- |
| Sources locales et PostgreSQL bancaire | Identifiants, références clients/cartes, transactions et labels originaux | `data/` ignoré par `.gitignore` ; accès CDC limité dans `governance/security/postgres-access.md`. |
| Bronze | Identifiants originaux, attributs clients/cartes, montants, lieux et labels | `ingestion/batch/ingest_batch.py` exclut `card_number`, `cvv`, `address`, `latitude`, `longitude` avant écriture. |
| Silver | Clients/cartes pseudonymisés, mais identifiants de transaction et labels conservés | `processing/common/pseudonymization.py`, `processing/silver/process_references.py`, `process_batch.py`, `process_stream.py`, `process_labels.py`. Règles dans `quality/great_expectations/expectations/` ; `quality/reporting.py` ne persiste que statistiques et noms de règles. |
| Gold et ML | Dimensions, faits, features et prédictions individuelles, montants et scores | `processing/gold/`, `machine_learning/features/build_features.py`, `machine_learning/inference/predict.py`. Le cube est agrégé. |
| PostgreSQL BI | Cube, alertes et performances agrégés ; aucune prédiction individuelle | `dashboards/superset/publish_bi.py`, `views.sql` et compte lecteur BI. |

Le HMAC-SHA256 de `processing/common/pseudonymization.py` utilise une clé de 256 bits chargée depuis `PSEUDONYMIZATION_KEY` dans `.env` et sépare les domaines `client` et `card`. `tests/test_pseudonymization.py` et les validations Silver antérieures couvrent déterminisme et relations ; aucune correspondance HMAC n'est persistée. La clé et les sources doivent rester protégées. Pseudonymisation signifie jointures encore possibles et risque de réidentification ; **ce n'est pas une anonymisation**. L'agrégation BI retire les lignes individuelles mais peut produire des cellules de faible effectif ; aucun seuil de suppression n'est implémenté.

Les protections de secrets, PostgreSQL et MinIO sont documentées dans `governance/security/secrets-management.md`, `postgres-access.md` et `minio-access.md`. Risques résiduels : sources locales et Bronze réidentifiables, identifiants de transaction encore présents en Silver/Gold/ML, historique Delta et sauvegardes, communications internes sans TLS, absence de gestionnaire centralisé de secrets et faibles effectifs BI. `pseudonymized=true` dans le registre ne signifie que la protection client/carte, pas celle de tous les identifiants.
