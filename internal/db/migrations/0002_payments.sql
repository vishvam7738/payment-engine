-- The bank clearing account is where money enters and leaves the system.
ALTER TABLE accounts ADD COLUMN code TEXT UNIQUE;

INSERT INTO accounts (name, code, allow_negative)
VALUES ('Bank clearing', 'bank_clearing', TRUE);

CREATE TABLE payments (
    id                    BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    -- UNIQUE is what stops a repeated request from charging twice.
    idempotency_key       TEXT        NOT NULL UNIQUE,
    customer_id           BIGINT      NOT NULL REFERENCES accounts (id),
    merchant_id           BIGINT      NOT NULL REFERENCES accounts (id),
    amount                BIGINT      NOT NULL CHECK (amount > 0),
    description           TEXT        NOT NULL,
    status                TEXT        NOT NULL CHECK (status IN ('pending', 'succeeded', 'failed')),
    failure_reason        TEXT,
    ledger_transaction_id BIGINT      UNIQUE REFERENCES ledger_transactions (id),
    created_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT different_accounts CHECK (customer_id <> merchant_id),
    CONSTRAINT succeeded_means_money_moved CHECK ((status = 'succeeded') = (ledger_transaction_id IS NOT NULL)),
    CONSTRAINT failed_means_reason_given CHECK ((status = 'failed') = (failure_reason IS NOT NULL))
);
