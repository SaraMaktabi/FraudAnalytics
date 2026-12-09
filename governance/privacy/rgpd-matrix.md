# Matrice technique des principes de protection

Ce tableau ne revendique **aucune conformité juridique complète**. Base légale, responsabilités formelles et durées légales restent à établir.

| Principe | Mesure | Preuve | Statut | Limite |
| --- | --- | --- | --- | --- |
| Finalité | Détection académique de fraude | `README.md`, scripts ML | Documentée | Base légale non établie. |
| Minimisation | Colonnes sensibles exclues, BI agrégée | `ingestion/batch/ingest_batch.py`, `dashboards/superset/publish_bi.py` | Implémentée/testée | Sources et Bronze réidentifiables. |
| Exactitude | Règles Great Expectations | `quality/validator.py`, `quality/reporting.py` | Implémentée/testée | Rectification personnelle non automatisée. |
| Conservation limitée | Durées proposées par couche | `governance/privacy/retention-policy.md` | Documentée seulement | Aucune purge active. |
| Confidentialité | HMAC, rôles PostgreSQL, compte MinIO pipeline, `.env` ignoré | `processing/common/pseudonymization.py`, `governance/security/`, `.gitignore` | Implémentée/testée en partie | Pas de TLS interne ni gestionnaire central. |
| Droits | Procédure d'accès, rectification, effacement | `governance/privacy/privacy-rights.md` | Documentée seulement | Aucun test réel ou automatisation. |
| Traçabilité | 34 objets, 388 colonnes, 74 liens, Delta et MLflow | `governance/catalog/`, `governance/lineage/` | Implémentée/testée | Lineage statique, sans capture d'exécution. |
| Protection dès la conception | Bronze/Silver/Gold, HMAC, cube | `processing/`, `dashboards/superset/` | Implémentée en partie | Faibles effectifs BI et identifiants transactionnels. |

Les classifications et responsabilités du registre sont proposées, non validées juridiquement.
