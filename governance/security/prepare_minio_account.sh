#!/bin/sh
# À exécuter ultérieurement dans l'image minio-client, jamais pendant GOV4.2.1.
set -eu

: "${MINIO_ENDPOINT:?MINIO_ENDPOINT required}"
: "${MINIO_ROOT_USER:?MINIO_ROOT_USER required}"
: "${MINIO_ROOT_PASSWORD:?MINIO_ROOT_PASSWORD required}"
: "${MINIO_PIPELINE_USER:?MINIO_PIPELINE_USER required}"
: "${MINIO_PIPELINE_PASSWORD:?MINIO_PIPELINE_PASSWORD required}"

POLICY_NAME=fraudanalytics-pipeline-v1
POLICY_FILE=/opt/project/governance/security/minio-pipeline-policy.json
test -r "$POLICY_FILE"
test "$MINIO_PIPELINE_USER" != "$MINIO_ROOT_USER"

# mc est déjà présent dans l'image minio-client. Aucune trace de commande.
mc alias set local "$MINIO_ENDPOINT" "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null

if mc admin user info local "$MINIO_PIPELINE_USER" >/dev/null 2>&1; then
    if mc admin user info local "$MINIO_PIPELINE_USER" | grep -Fq "$POLICY_NAME"; then
        echo "Compte existant avec la politique attendue ; aucune modification."
        exit 0
    fi
    echo "Compte existant sans politique vérifiée ; intervention manuelle requise." >&2
    exit 1
fi

if mc admin policy info local "$POLICY_NAME" >/dev/null 2>&1; then
    echo "Nom de politique déjà utilisé ; vérifier son contenu avant création du compte." >&2
    exit 1
fi

mc admin policy create local "$POLICY_NAME" "$POLICY_FILE" >/dev/null
mc admin user add local "$MINIO_PIPELINE_USER" "$MINIO_PIPELINE_PASSWORD" >/dev/null
mc admin policy attach local "$POLICY_NAME" --user "$MINIO_PIPELINE_USER" >/dev/null
echo "Compte technique créé et politique attachée."
