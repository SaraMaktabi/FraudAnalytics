# GOV6 — Bilan de validation de la gouvernance

## Vérifié pendant GOV6

| Contrôle | Résultat |
| --- | --- |
| Registre et snapshot JSON | 34 objets chacun ; 34 identifiants uniques ; 388 colonnes dans le snapshot ; aucun identifiant de snapshot inconnu. |
| Lineage JSON | 74 relations : 47 data, 20 validation, 4 control, 3 execution ; aucune référence source ou destination inconnue parmi le registre et les extensions déclarées. |
| Tests unitaires sans Spark | 16/16 réussis : 5 métadonnées, 6 publication du catalogue, 5 lineage. |
| PostgreSQL via governance_reader | **Incomplet pendant GOV6** : la commande de validation a échoué sur une erreur de quoting SQL (`psycopg.ProgrammingError`, `%I` interprété comme placeholder). Aucun résultat SQL de cette commande n'est revendiqué. Aucune publication ou mutation n'a eu lieu. |
| Fichiers de gouvernance | Quatre répertoires `catalog`, `lineage`, `security`, `privacy` présents ; documents créés ici sous `governance/`. |
| Visibilité Git et secrets | Les fichiers contrôlés ne sont pas ignorés. Aucune correspondance exacte pour les valeurs actuelles de 18 variables sensibles dans les fichiers `governance/` ; contrôle limité à ces valeurs connues. |

Le contrôle des références de lineage est couvert par `tests/test_lineage.py` ; celui des identifiants et colonnes du snapshot par les tests de métadonnées et de publication. La recherche de valeurs sensibles connues ne détecte pas les secrets inconnus ou anciens ; les contrôles de GOV4.3.2 couvrent aussi les fichiers suivis et l'historique accessible.

## Résultats des étapes précédentes, non réexécutés ici

- GOV1–GOV2 : registre de 34 objets ; collecte complète de 34 succès et 388 colonnes ; catalogue PostgreSQL publié avec 34 datasets, 388 colonnes et 1 run. Collecte ciblée Delta validée en 75,02 s ; collecte BI en 0,64 s.
- GOV3 : 74 relations publiées ; 47 data, 20 validation, 4 control et 3 execution. Les analyses SQL de provenance et l'idempotence avaient été validées lors des étapes précédentes.
- GOV4 : compte MinIO pipeline et restrictions PostgreSQL validés. Matrice CONNECT de 8 rôles × 6 bases contrôlée : 48 couples, dont 40 hors périmètre refusés. Les sept nouvelles connexions TCP techniques et le contrôle BI/catalogue ont réussi auparavant.
- GOV4.2.3 : application Spark Master `app-20261209115817-0000` : accès S3A, Delta temporaire avec MERGE/overwrite et chargement Random Forest réussis. Application Airflow `app-20261209195559-0000` : lecture de trois lignes de `gold.dim_mcc` avec un seul cœur réussie. Multipart MinIO validé. Ces validations n'ont pas été répétées pendant GOV6.
- GOV5 : quatre documents de protection créés ; politiques de conservation et droits des personnes sont proposés, non activés.

## Couverture du cahier des charges

| Volet | Couverture académique technique | Limite |
| --- | --- | --- |
| Catalogue de métadonnées | Registre, snapshot et quatre tables SQL | Actualisation manuelle, pas de collecte continue. |
| Data Lineage | Graphe déclaratif et analyses SQL upstream/downstream | Statique au niveau dataset, pas d'observation d'exécution. |
| Sécurité | Comptes techniques MinIO/PostgreSQL, secrets hors Git, droits ciblés | Rotation non effectuée, réutilisation locale de certains mots de passe, identifiant root MinIO dans l'historique Git, pas de TLS interne ; base `fraudanalytics` non restreinte. |
| Protection et principes RGPD | Exclusions Bronze, HMAC client/carte, BI agrégée, matrice des principes | Pseudonymisation partielle ; agrégats fins réidentifiables ; conservation non appliquée et droits des personnes non automatisés. |

Les pipelines complets n'ont pas été réexécutés après le durcissement. Aucune conclusion de conformité juridique complète n'est formulée. Le contrôle SQL GOV6 incomplet doit rester visible lors de la soutenance, même si les effectifs et droits avaient été validés auparavant.
