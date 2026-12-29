-- Where to tell each merchant about their payments and refunds.
CREATE TABLE webhooks (
    account_id BIGINT      PRIMARY KEY REFERENCES accounts (id),
    url        TEXT        NOT NULL,
    secret     TEXT        NOT NULL, -- signs the messages, so it cannot be stored as a hash
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Messages to send. Each one is saved together with the change it is about, so a
-- crash can never lose it.
CREATE TABLE webhook_events (
    id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    account_id      BIGINT      NOT NULL REFERENCES webhooks (account_id),
    type            TEXT        NOT NULL,
    payload         JSON        NOT NULL, -- JSON, unlike JSONB, keeps the exact bytes
    attempts        INT         NOT NULL DEFAULT 0,
    -- NULL once it is delivered, or once we gave up.
    next_attempt_at TIMESTAMPTZ DEFAULT now(),
    delivered_at    TIMESTAMPTZ,
    last_error      TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT delivered_is_not_sent_again CHECK (delivered_at IS NULL OR next_attempt_at IS NULL)
);

CREATE INDEX webhook_events_due_idx ON webhook_events (next_attempt_at) WHERE next_attempt_at IS NOT NULL;
