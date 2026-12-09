# Conservation proposée

Ces durées sont des propositions académiques, **pas des obligations légales vérifiées**. Elles partent de l'ingestion ou de la création de l'objet, jamais de la date historique 2015–2019 portée par une transaction. Elles ne sont pas appliquées automatiquement.

| Objet | Durée proposée | Départ et justification |
| --- | --- | --- |
| Sources brutes/préparées et PostgreSQL source | 12 mois | Dernière ingestion validée ; rejouabilité académique. |
| Bronze et topic Kafka | 12 mois | Première ingestion de la version ; audit/rejeu. La rétention Kafka est distincte. |
| Silver et checkpoints Bronze/Silver | 12 mois | Création de version/checkpoint ; reprise et vérification. |
| Gold, ML features/prédictions et checkpoint Gold | 12 mois | Création de version/checkpoint ; reproductibilité KPI/ML. |
| Résultats qualité | 24 mois | Validation enregistrée ; piste d'audit sans valeurs individuelles. |
| Modèles Spark natifs et artefacts MLflow | 12 mois | Dernière évaluation ; rechargement scientifique. |
| Logs Airflow et applicatifs | 30 jours | Événement ; diagnostic limité. |
| Catalogue, snapshot et lineage | 24 mois | Collecte/publication ; provenance. |
| Tables et vues PostgreSQL BI | 12 mois | Dernière publication ; restitution. |

Une purge future doit suivre `governance/lineage/lineage.json` pour inclure dérivés, exports et sauvegardes. Sur Delta, une suppression logique ne retire pas les anciens fichiers : contrôler versions, time travel, journaux et checkpoints avant tout `VACUUM`. Sur MinIO, considérer anciennes versions, objets temporaires et sauvegardes ; sur PostgreSQL, tables et sauvegardes ; sur Kafka, messages et offsets. Supprimer les modèles et artefacts dérivés seulement après décision sur la reproductibilité. Aucun `VACUUM`, suppression ou calendrier de purge n'est lancé ici. Le registre garde `retention_policy=pending_definition` jusqu'à décision formelle.
