CREATE TABLE communication_email.account_generation (
    account_generation_id varchar(256) PRIMARY KEY
        CHECK (length(btrim(account_generation_id)) > 0),
    provider varchar(64),
    created_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
    erased_at timestamptz,
    CHECK (
        (erased_at IS NULL AND provider = 'gmail')
        OR (erased_at IS NOT NULL AND provider IS NULL)
    )
);

CREATE TABLE communication_email.email (
    email_id uuid PRIMARY KEY,
    account_generation_id varchar(256) NOT NULL
        REFERENCES communication_email.account_generation (account_generation_id)
        ON DELETE RESTRICT,
    source_message_id varchar(256) NOT NULL
        CHECK (length(btrim(source_message_id)) > 0),
    UNIQUE (account_generation_id, source_message_id)
);

CREATE INDEX email_account_generation
    ON communication_email.email (account_generation_id);

CREATE TABLE communication_email.event_receipt (
    event_id uuid PRIMARY KEY,
    email_id uuid NOT NULL
        REFERENCES communication_email.email (email_id)
        ON DELETE CASCADE,
    canonical_content_hash bytea NOT NULL
        CHECK (octet_length(canonical_content_hash) = 32),
    occurred_at timestamptz NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
    content_applied boolean NOT NULL DEFAULT false,
    latest_outcome_applied boolean NOT NULL DEFAULT false,
    UNIQUE (email_id, event_id)
);

CREATE TABLE communication_email.email_content (
    email_id uuid PRIMARY KEY
        REFERENCES communication_email.email (email_id)
        ON DELETE CASCADE,
    source_thread_id varchar(256),
    sender_name text,
    sender_address text,
    subject text,
    received_at timestamptz,
    body_text text NOT NULL
        CHECK (octet_length(body_text) <= 1000000),
    content_event_id uuid NOT NULL,
    FOREIGN KEY (email_id, content_event_id)
        REFERENCES communication_email.event_receipt (email_id, event_id)
        ON DELETE CASCADE
);

CREATE TABLE communication_email.latest_retrieval (
    email_id uuid PRIMARY KEY
        REFERENCES communication_email.email (email_id)
        ON DELETE CASCADE,
    latest_event_id uuid NOT NULL,
    outcome varchar(8) NOT NULL
        CHECK (outcome IN ('complete', 'partial')),
    partial_reason varchar(32),
    partial_body_text text
        CHECK (
            partial_body_text IS NULL
            OR octet_length(partial_body_text) <= 1000000
        ),
    FOREIGN KEY (email_id, latest_event_id)
        REFERENCES communication_email.event_receipt (email_id, event_id)
        ON DELETE CASCADE,
    CHECK (
        (outcome = 'complete' AND partial_reason IS NULL AND partial_body_text IS NULL)
        OR (
            outcome = 'partial'
            AND partial_reason IS NOT NULL
            AND partial_body_text IS NOT NULL
        )
    )
);

CREATE TABLE communication_email.content_warning (
    email_id uuid NOT NULL
        REFERENCES communication_email.email_content (email_id)
        ON DELETE CASCADE,
    warning_code varchar(64) NOT NULL
        CHECK (length(btrim(warning_code)) > 0),
    PRIMARY KEY (email_id, warning_code)
);

CREATE TABLE communication_email.retrieval_warning (
    email_id uuid NOT NULL
        REFERENCES communication_email.latest_retrieval (email_id)
        ON DELETE CASCADE,
    warning_code varchar(64) NOT NULL
        CHECK (length(btrim(warning_code)) > 0),
    PRIMARY KEY (email_id, warning_code)
);

CREATE FUNCTION communication_email.erase_account_generation(
    p_account_generation_id varchar(256)
) RETURNS void
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, communication_email
AS $function$
BEGIN
    IF p_account_generation_id IS NULL
       OR length(btrim(p_account_generation_id)) = 0 THEN
        RAISE EXCEPTION 'account generation identifier is required'
            USING ERRCODE = '22023';
    END IF;

    PERFORM pg_advisory_xact_lock(
        hashtextextended(p_account_generation_id, 673845219)
    );

    INSERT INTO communication_email.account_generation (
        account_generation_id, provider, erased_at
    )
    VALUES (
        p_account_generation_id, NULL, CURRENT_TIMESTAMP
    )
    ON CONFLICT (account_generation_id) DO NOTHING;

    PERFORM 1
    FROM communication_email.account_generation
    WHERE account_generation_id = p_account_generation_id
    FOR UPDATE;

    DELETE FROM communication_email.email
    WHERE account_generation_id = p_account_generation_id;

    UPDATE communication_email.account_generation
    SET provider = NULL,
        erased_at = COALESCE(erased_at, CURRENT_TIMESTAMP)
    WHERE account_generation_id = p_account_generation_id;
END;
$function$;

REVOKE ALL ON FUNCTION communication_email.erase_account_generation(varchar) FROM PUBLIC;

GRANT SELECT (account_generation_id, provider, erased_at)
    ON communication_email.account_generation TO email_persistence_app;
GRANT INSERT (account_generation_id, provider)
    ON communication_email.account_generation TO email_persistence_app;

GRANT SELECT (email_id, account_generation_id, source_message_id)
    ON communication_email.email TO email_persistence_app;
GRANT INSERT (email_id, account_generation_id, source_message_id)
    ON communication_email.email TO email_persistence_app;

GRANT SELECT (
    event_id, email_id, canonical_content_hash, occurred_at,
    content_applied, latest_outcome_applied
)
    ON communication_email.event_receipt TO email_persistence_app;
GRANT INSERT (
    event_id, email_id, canonical_content_hash, occurred_at
)
    ON communication_email.event_receipt TO email_persistence_app;
GRANT UPDATE (content_applied, latest_outcome_applied)
    ON communication_email.event_receipt TO email_persistence_app;

GRANT SELECT (email_id, content_event_id)
    ON communication_email.email_content TO email_persistence_app;
GRANT INSERT (
    email_id, source_thread_id, sender_name, sender_address, subject,
    received_at, body_text, content_event_id
)
    ON communication_email.email_content TO email_persistence_app;
GRANT UPDATE (
    source_thread_id, sender_name, sender_address, subject,
    received_at, body_text, content_event_id
)
    ON communication_email.email_content TO email_persistence_app;
GRANT SELECT (email_id) ON communication_email.content_warning TO email_persistence_app;
GRANT DELETE ON communication_email.content_warning TO email_persistence_app;
GRANT INSERT ON communication_email.content_warning TO email_persistence_app;

GRANT SELECT (email_id, latest_event_id)
    ON communication_email.latest_retrieval TO email_persistence_app;
GRANT INSERT (
    email_id, latest_event_id, outcome, partial_reason, partial_body_text
)
    ON communication_email.latest_retrieval TO email_persistence_app;
GRANT UPDATE (
    latest_event_id, outcome, partial_reason, partial_body_text
)
    ON communication_email.latest_retrieval TO email_persistence_app;
GRANT SELECT (email_id) ON communication_email.retrieval_warning TO email_persistence_app;
GRANT DELETE ON communication_email.retrieval_warning TO email_persistence_app;
GRANT INSERT ON communication_email.retrieval_warning TO email_persistence_app;

GRANT USAGE ON SCHEMA communication_email TO email_persistence_app;
GRANT USAGE ON SCHEMA communication_email TO email_persistence_erasure;
GRANT EXECUTE ON FUNCTION communication_email.erase_account_generation(varchar)
    TO email_persistence_erasure;
