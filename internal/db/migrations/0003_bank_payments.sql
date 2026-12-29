-- While the bank is working on a payment, the money waits in this account.
INSERT INTO accounts (name, code) VALUES ('Held for payments in progress', 'payments_held');

ALTER TABLE payments
    -- Customer to held, when the payment is created.
    ADD COLUMN hold_transaction_id    BIGINT UNIQUE REFERENCES ledger_transactions (id),
    -- Held back to customer, when the bank says no.
    ADD COLUMN release_transaction_id BIGINT UNIQUE REFERENCES ledger_transactions (id),
    ADD COLUMN bank_transfer_id       TEXT,
    ADD COLUMN workflow_started_at    TIMESTAMPTZ,
    ADD CONSTRAINT failed_returns_held_money CHECK (
        (status = 'failed' AND hold_transaction_id IS NOT NULL) = (release_transaction_id IS NOT NULL));

-- Finds payments whose workflow was never started, for example after a crash.
CREATE INDEX payments_not_started_idx ON payments (created_at)
    WHERE status = 'pending' AND workflow_started_at IS NULL;

-- The fake bank's own records. It plays the part of another company, so the
-- payment engine never reads this schema. It can only ask over gRPC.
CREATE SCHEMA bank;

CREATE TABLE bank.transfers (
    id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    reference  TEXT        NOT NULL UNIQUE,
    amount     BIGINT      NOT NULL CHECK (amount > 0),
    approved   BOOLEAN     NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
