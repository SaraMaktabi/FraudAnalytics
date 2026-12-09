# Demandes relatives aux données : procédure théorique

Cette procédure n'est ni automatisée ni testée. Elle ne présume ni consentement, ni base légale, ni délai juridique.

1. Recevoir la demande d'accès, rectification ou effacement par un canal sûr ; vérifier identité et autorité hors des pipelines, sans inscrire d'identifiant personnel dans les logs publics.
2. Repérer les sources avec un identifiant d'origine autorisé. Utiliser `governance/catalog/datasets.json`, `catalog_datasets`, `governance/lineage/lineage.json` et `catalog_lineage` pour trouver les dérivés. Le lineage est statique, au niveau dataset, sans preuve qu'une personne y figure.
3. Rapprocher client/carte avec la clé HMAC et les domaines appropriés dans un environnement autorisé. Un pseudonyme seul ne permet pas de retrouver une personne sans identifiant candidat et clé. Les identifiants de transaction et labels peuvent rester en clair.
4. Pour l'accès, extraire uniquement les enregistrements vérifiés ; pour la rectification, corriger la source autorisée puis planifier la propagation Bronze, Silver, Gold, BI et ML ; pour l'effacement, traiter aussi versions Delta, checkpoints, Kafka, MinIO, sauvegardes, exports et modèles.
5. Évaluer séparément l'impact sur les modèles entraînés et agrégats, puis contrôler les résidus sans exposer les valeurs individuelles. Un retrait ou réentraînement peut être nécessaire ; il n'est pas automatisé.

Une suppression logique ou une rotation de clé ne garantit pas l'effacement des historiques. Aucune demande réelle n'a été traitée ou validée.
