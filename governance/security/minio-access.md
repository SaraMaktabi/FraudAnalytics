# Accès MinIO proposés pour FraudAnalytics

Cette politique est **préparée, non activée**. Elle couvre uniquement `bronze`, `silver`, `gold` et `mlartifacts`. Aucun droit `admin:*`, gestion des utilisateurs, buckets ou politiques n'est accordé au compte pipeline.

| Opération | Bronze | Silver | Gold | mlartifacts | Justification |
|---|---|---|---|---|---|
| Lister et localiser le bucket | Oui | Oui | Oui | Oui | Découverte S3A, journaux Delta et artefacts |
| Lire les objets | Oui | Oui | Oui | Oui | Sources des jobs, historiques Delta, modèles natifs |
| Écrire les objets | Oui | Oui | Oui | Oui | Delta, checkpoints, résultats qualité, modèles et artefacts MLflow côté client |
| Supprimer les objets | Oui | Oui | Oui | `spark-models/*` uniquement | Overwrite, MERGE, nettoyage des écritures temporaires et modèles natifs |
| Lister/annuler les uploads multipart | Oui | Oui | Oui | Oui | Écritures S3A volumineuses et leur nettoyage |

Les permissions `GetBucketLocation`, `ListBucket` et `ListBucketMultipartUploads` portent uniquement sur les quatre ARN de buckets. `GetObject`, `PutObject`, `AbortMultipartUpload` et `ListMultipartUploadParts` portent sur leurs objets. `DeleteObject` couvre les trois buckets Delta, car les scripts utilisent `overwrite`, MERGE et checkpoints à plusieurs chemins ; il est restreint à `spark-models/*` dans `mlartifacts`. Les artefacts MLflow déposés sous les chemins des expériences peuvent nécessiter une suppression lors d'autres workflows : ce besoin n'est pas démontré ici et doit être testé avant activation.

## MLflow Server

Le Compose lance MLflow 2.17.2 avec `--no-serve-artifacts`, `--default-artifact-root s3://mlartifacts` et `--artifacts-destination s3://mlartifacts`. Les scripts clients Spark utilisent `mlflow.log_dict` et la sauvegarde native `PipelineModel.write().save()` ; les artefacts sont envoyés directement par les clients. Aucun accès objet MinIO du processus serveur n'est démontré nécessaire pour ces chemins. La suppression de ses variables AWS exige cependant un test ciblé de tracking, consultation des runs et upload/download depuis un client avant adoption.

## Activation future

1. Générer localement `MINIO_PIPELINE_PASSWORD` fort et distinct dans `.env`. Définir `MINIO_PIPELINE_USER` ; ne pas versionner `.env`.
2. Depuis l'image `fraudanalytics-minio-client:RELEASE.2025-08-13T08-35-41Z`, monter `governance/security` en lecture seule et exécuter `prepare_minio_account.sh` avec les variables d'environnement. Le script ne remplace jamais un compte ou une politique préexistants ; un conflit demande une revue manuelle. Il est sans effet lors d'une seconde exécution après succès. Après un échec intermédiaire, vérifier manuellement l'état avant reprise.
3. Tester avec le nouveau compte : lecture des quatre buckets ; écriture, lecture, listing, multipart et nettoyage sur des préfixes **isolés** ; refus sur un bucket non autorisé et refus des commandes `mc admin`.
4. Préparer la substitution des variables AWS dans Spark Master, Spark Worker et Airflow Scheduler ; recréer uniquement ces services lors d'une étape autorisée. Valider les pipelines Bronze/Silver/Gold, checkpoints, MERGE, overwrite, qualité, publication BI, modèles et artefacts MLflow avant retrait de root.
5. Évaluer séparément le serveur MLflow ; avec `--no-serve-artifacts`, retirer ses credentials root seulement après validation ciblée, puis recréer uniquement MLflow.

## Retour arrière

En cas de régression, restaurer les références de variables AWS précédentes dans Compose et recréer uniquement les services concernés, sans supprimer les buckets, tables Delta ou checkpoints. Garder le compte technique pour diagnostic ; sa suppression ou une rotation des credentials root doit faire l'objet d'une décision distincte.

Le compte unique pipeline reste large à l'intérieur des quatre buckets. Des politiques séparées par job ou par couche seraient plus strictes, mais nécessiteraient une orchestration et des validations supplémentaires. Aucun test d'autorisation effectif n'a été réalisé pendant GOV4.2.1.
