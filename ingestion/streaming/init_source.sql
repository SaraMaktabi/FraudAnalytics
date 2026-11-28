-- Initialisation idempotente de la base source bancaire FraudAnalytics.

CREATE TABLE IF NOT EXISTS public.transactions (
    id              TEXT PRIMARY KEY,
    date            TEXT NOT NULL,
    client_id       TEXT NOT NULL,
    card_id         TEXT NOT NULL,
    amount          TEXT NOT NULL,
    use_chip        TEXT NOT NULL,
    merchant_id     TEXT NOT NULL,
    merchant_city   TEXT NOT NULL,
    merchant_state  TEXT,
    zip             TEXT,
    mcc             TEXT NOT NULL,
    errors          TEXT
);

GRANT CONNECT ON DATABASE banking_source TO cdc_user;
GRANT USAGE ON SCHEMA public TO cdc_user;
GRANT SELECT ON TABLE public.transactions TO cdc_user;

DO $$
DECLARE
    publication_exists BOOLEAN;
    publication_is_valid BOOLEAN;
BEGIN
    SELECT EXISTS (
        SELECT 1
        FROM pg_publication
        WHERE pubname = 'fraud_transactions_pub'
    )
    INTO publication_exists;

    IF NOT publication_exists THEN
        EXECUTE 'CREATE PUBLICATION fraud_transactions_pub FOR TABLE public.transactions';
    ELSE
        SELECT
            NOT puballtables
            AND pubinsert
            AND pubupdate
            AND pubdelete
            AND pubtruncate
            AND (
                SELECT COUNT(*)
                FROM pg_publication_rel pr
                WHERE pr.prpubid = p.oid
            ) = 1
            AND EXISTS (
                SELECT 1
                FROM pg_publication_rel pr
                JOIN pg_class c ON c.oid = pr.prrelid
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE pr.prpubid = p.oid
                  AND n.nspname = 'public'
                  AND c.relname = 'transactions'
            )
        INTO publication_is_valid
        FROM pg_publication p
        WHERE p.pubname = 'fraud_transactions_pub';

        IF NOT publication_is_valid THEN
            RAISE EXCEPTION
                'Publication fraud_transactions_pub existe avec une configuration inattendue';
        END IF;
    END IF;
END
$$;
