# Gestion des secrets FraudAnalytics

## Protections effectives

Les secrets locaux résident dans `.env`, ignoré par Git ; `data/` est également ignoré. `.env.example` contient des exemples fictifs et ne doit pas recevoir de credentials réels. Docker Compose exige les variables sensibles ci-dessous et échoue si elles sont absentes. Les noms d'utilisateur techniques non secrets et les paramètres de ports, hôtes et buckets peuvent garder leurs valeurs de repli.

Variables rendues obligatoires dans GOV4.3.2 : `POSTGRES_SUPERUSER_PASSWORD`, `CDC_DB_PASSWORD`, `MLFLOW_DB_PASSWORD`, `AIRFLOW_DB_PASSWORD`, `SUPERSET_DB_PASSWORD`, `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`. Étaient déjà obligatoires : `MINIO_PIPELINE_USER`, `MINIO_PIPELINE_PASSWORD`, `PSEUDONYMIZATION_KEY`, `BI_PUBLISH_USER`, `BI_PUBLISH_PASSWORD`, `BI_READ_USER`, `BI_READ_PASSWORD`, `AIRFLOW_ADMIN_USER`, `AIRFLOW_ADMIN_PASSWORD`, `SUPERSET_SECRET_KEY`, `SUPERSET_ADMIN_USER`, `SUPERSET_ADMIN_PASSWORD`, `GRAFANA_ADMIN_PASSWORD`.

Les rôles PostgreSQL CDC, Airflow, MLflow, Superset, BI et gouvernance ont des périmètres séparés. Spark Master, Spark Worker et Airflow Scheduler utilisent le compte technique MinIO pipeline ; le serveur MLflow en mode `--no-serve-artifacts` ne reçoit plus de credentials MinIO. Le compte root MinIO reste réservé au serveur et aux opérations d'initialisation et d'administration.

## POSTGRES_USER

Dans Compose, le conteneur PostgreSQL reçoit `POSTGRES_USER` depuis `POSTGRES_SUPERUSER` et son healthcheck utilise cette variable du conteneur. La variable `POSTGRES_USER` du fichier `.env` est différente de `POSTGRES_SUPERUSER`, mais n'est pas utilisée par cette définition Compose ; les scripts d'administration et le simulateur utilisent `POSTGRES_SUPERUSER`. Les deux variables de mot de passe correspondantes ont la même valeur locale au moment de l'audit. Ne pas modifier `POSTGRES_USER` sans vérifier les usages manuels et externes.

## Rotation préparée, non exécutée

1. **PostgreSQL** : inventorier les rôles consommateurs et leurs bases, sauvegarder la configuration actuelle sans l'exposer, changer un seul mot de passe de rôle à la fois, mettre à jour `.env`, recréer uniquement les services consommateurs concernés, tester une nouvelle connexion et la santé. En cas d'échec, restaurer uniquement le mot de passe précédent et les services concernés. Commencer par les rôles applicatifs ; traiter le superutilisateur séparément.
2. **MinIO root** : créer et vérifier un accès administrateur de secours, changer l'identifiant et/ou le mot de passe root dans `.env` et MinIO selon la procédure de l'image, recréer seulement MinIO et ses clients d'administration, vérifier buckets et politiques. Retour arrière : restaurer la paire précédente si toujours valide et les conteneurs concernés. Ne pas confondre cette opération avec les credentials pipeline déjà migrés.
3. **Comptes techniques MinIO et PostgreSQL** : créer ou mettre à jour le secret d'un compte à la fois, mettre à jour `.env` et les seuls services consommateurs, vérifier lecture/écriture autorisées et refus hors périmètre. Revenir à l'ancien credential si les contrôles échouent, puis retester. Prévoir une fenêtre de maintenance pour les services qui ne rechargent pas leurs variables d'environnement à chaud.

Ne jamais mettre de secret dans les arguments de commande, les journaux, les rapports ou les artefacts Git. Les valeurs de repli fictives dans l'historique ne doivent pas être utilisées comme credentials réels.

## Contrôle Git et limites

GOV4.3.2 : `.env` et `data/` sont ignorés et absents des fichiers suivis. Recherche exacte des valeurs de 18 variables sensibles actuelles dans les fichiers suivis et 11 commits accessibles : seul l'identifiant actuel du compte root MinIO correspond à l'exemple historique dans `.env.example` et `docker-compose.yml` ; aucun mot de passe actuel n'a été trouvé. Ce contrôle ne prouve pas l'absence d'anciens secrets inconnus, de dépôts distants ou de forks. L'identifiant root prévisible justifie une rotation planifiée de cette paire, sans urgence déduite pour son mot de passe non exposé.

## Risques résiduels

Les variables d'environnement restent visibles aux administrateurs Docker ; plusieurs mots de passe peuvent être réutilisés localement. Les communications internes PostgreSQL, MinIO et MLflow ne sont pas protégées par TLS, et aucun gestionnaire centralisé de secrets n'est déployé. Un déploiement de production demanderait une rotation contrôlée, TLS interne, des secrets injectés par un gestionnaire dédié et un contrôle continu des fuites.
