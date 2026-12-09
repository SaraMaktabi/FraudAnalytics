# GOV4.3.1 — accès CONNECT PostgreSQL

## Matrice vérifiée

| Base | Propriétaire | Accès techniques nécessaires | PUBLIC avant | Restriction appliquée |
| --- | --- | --- | --- | --- |
| airflow | airflow_user | airflow_user | oui | CONNECT PUBLIC retiré |
| mlflow | mlflow_user | mlflow_user | oui | CONNECT PUBLIC retiré |
| superset | superset_user | superset_user | oui | CONNECT PUBLIC retiré |
| banking_source | fraudanalytics | cdc_user, propriétaire administrateur | oui | CONNECT PUBLIC retiré |
| fraudanalytics_bi | fraudanalytics | fraudanalytics_bi_publisher, fraudanalytics_bi_reader, propriétaire administrateur | oui | CONNECT PUBLIC retiré |
| fraudanalytics_governance | fraudanalytics | governance_publisher, governance_reader, propriétaire administrateur | non | aucune modification |
| fraudanalytics | fraudanalytics | administrateur, cdc_user ; autres usages locaux à confirmer | oui | aucune modification |

Les bases `postgres`, `template0` et `template1` restent hors périmètre. Les rôles techniques ne sont membres d'aucun autre rôle technique vérifié. Les propriétaires et superutilisateurs conservent leurs accès. La suppression de CONNECT ne ferme aucune session existante. Les droits sur les schémas et tables ne sont pas modifiés.

## Retour arrière ciblé

Exécuter uniquement pour les bases effectivement modifiées, avec le rôle administrateur :

```sql
BEGIN;
SET LOCAL statement_timeout = '5s';
SET LOCAL lock_timeout = '3s';
GRANT CONNECT ON DATABASE airflow TO PUBLIC;
GRANT CONNECT ON DATABASE mlflow TO PUBLIC;
GRANT CONNECT ON DATABASE superset TO PUBLIC;
GRANT CONNECT ON DATABASE banking_source TO PUBLIC;
GRANT CONNECT ON DATABASE fraudanalytics_bi TO PUBLIC;
COMMIT;
```

Les bases `airflow`, `mlflow` et `superset` avaient l'ACL PostgreSQL par défaut ; ce retour arrière rétablit les permissions effectives mais peut laisser une ACL explicite équivalente. Aucun rôle, base ou donnée n'est supprimé.

## Limites

L'usage exact de `POSTGRES_USER` par tous les outils locaux doit être confirmé avant de restreindre `fraudanalytics`. Le rôle administrateur `fraudanalytics` est superutilisateur ; son périmètre ne se réduit pas par des ACL CONNECT. Les communications internes PostgreSQL restent non chiffrées dans l'infrastructure locale.

## Validation réelle GOV4.3.1 bis

La restriction est appliquée sur airflow, mlflow, superset, banking_source et fraudanalytics_bi. La matrice effective de 8 rôles × 6 bases, vérifiée avec has_database_privilege, accorde uniquement : cdc_user → banking_source ; airflow_user → airflow ; mlflow_user → mlflow ; superset_user → superset ; les deux rôles BI → fraudanalytics_bi ; les deux rôles gouvernance → fraudanalytics_governance. Les 40 autres couples sont refusés. Les sept nouvelles connexions TCP avec SELECT 1 ont réussi. Le test CDC positif et négatif avait déjà réussi et n'a pas été répété. Le lecteur BI lit v_kpi_global : 6 734 248 transactions et 7 798 fraudes. Le lecteur gouvernance lit 34 datasets, 388 colonnes et 74 relations. fraudanalytics reste inchangée. Les refus TCP des autres couples n'ont pas été testés individuellement ; ils ont été contrôlés par has_database_privilege.
