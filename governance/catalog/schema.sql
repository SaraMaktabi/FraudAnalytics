-- Exécuter uniquement dans fraudanalytics_governance avec governance_publisher.
CREATE TABLE IF NOT EXISTS catalog_runs (
    run_id CHAR(64) PRIMARY KEY,
    collected_at_utc TIMESTAMPTZ NOT NULL,
    published_at_utc TIMESTAMPTZ NOT NULL DEFAULT now(),
    dataset_count INTEGER NOT NULL CHECK (dataset_count >= 0),
    success_count INTEGER NOT NULL CHECK (success_count >= 0),
    partial_count INTEGER NOT NULL CHECK (partial_count >= 0),
    error_count INTEGER NOT NULL CHECK (error_count >= 0),
    CHECK (dataset_count = success_count + partial_count + error_count)
);

CREATE TABLE IF NOT EXISTS catalog_datasets (
    dataset_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    layer TEXT NOT NULL,
    object_type TEXT NOT NULL CHECK (object_type IN ('table', 'view')),
    storage_format TEXT NOT NULL,
    location TEXT NOT NULL,
    description TEXT NOT NULL,
    classification TEXT NOT NULL CHECK (classification IN ('internal', 'confidential', 'restricted')),
    owner_role TEXT NOT NULL,
    contains_personal_data BOOLEAN NOT NULL,
    pseudonymized BOOLEAN NOT NULL,
    retention_policy TEXT NOT NULL,
    producers JSONB NOT NULL,
    sources JSONB NOT NULL,
    declared_partitions JSONB NOT NULL,
    observed_partitions JSONB,
    size_bytes BIGINT CHECK (size_bytes IS NULL OR size_bytes >= 0),
    file_count BIGINT CHECK (file_count IS NULL OR file_count >= 0),
    last_modified_at TIMESTAMPTZ,
    delta_version BIGINT CHECK (delta_version IS NULL OR delta_version >= 0),
    last_commit_at TIMESTAMPTZ,
    last_operation TEXT,
    row_count BIGINT CHECK (row_count IS NULL OR row_count >= 0),
    row_count_accuracy TEXT NOT NULL CHECK (row_count_accuracy IN ('exact', 'estimated', 'unavailable')),
    observed_object_type TEXT,
    collection_status TEXT NOT NULL CHECK (collection_status IN ('success', 'partial', 'error')),
    collected_at_utc TIMESTAMPTZ NOT NULL,
    run_id CHAR(64) NOT NULL REFERENCES catalog_runs(run_id),
    declarative_metadata JSONB NOT NULL,
    technical_metadata JSONB NOT NULL
);

CREATE TABLE IF NOT EXISTS catalog_columns (
    dataset_id TEXT NOT NULL REFERENCES catalog_datasets(dataset_id) ON DELETE CASCADE,
    column_name TEXT NOT NULL,
    ordinal_position INTEGER NOT NULL CHECK (ordinal_position > 0),
    data_type TEXT NOT NULL,
    is_nullable BOOLEAN NOT NULL,
    PRIMARY KEY (dataset_id, column_name),
    UNIQUE (dataset_id, ordinal_position)
);

-- Les identifiants source/target peuvent désigner les objets externes du registre.
-- Les FK optionnelles ne sont renseignées que pour les datasets catalogués.
CREATE TABLE IF NOT EXISTS catalog_lineage (
    source_id TEXT NOT NULL,
    target_id TEXT NOT NULL,
    relation_type TEXT NOT NULL,
    source_dataset_id TEXT REFERENCES catalog_datasets(dataset_id),
    target_dataset_id TEXT REFERENCES catalog_datasets(dataset_id),
    documented_at_utc TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (source_id, target_id, relation_type),
    CHECK (source_id <> target_id)
);

CREATE INDEX IF NOT EXISTS catalog_datasets_layer_idx ON catalog_datasets(layer);
CREATE INDEX IF NOT EXISTS catalog_datasets_run_idx ON catalog_datasets(run_id);
CREATE INDEX IF NOT EXISTS catalog_runs_collected_idx ON catalog_runs(collected_at_utc DESC);
CREATE INDEX IF NOT EXISTS catalog_lineage_target_idx ON catalog_lineage(target_id);
