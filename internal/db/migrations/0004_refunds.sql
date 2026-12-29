-- While the bank is working on a refund, the money waits in this account.
INSERT INTO accounts (name, code) VALUES ('Held for refunds in progress', 'refunds_held');

ALTER TABLE payments
    -- Total of this payment's refunds, including ones still in progress.
    ADD COLUMN refunded_amount BIGINT NOT NULL DEFAULT 0,
    -- A last line of defence: the code checks this first.
    ADD CONSTRAINT refunds_within_payment CHECK (refunded_amount BETWEEN 0 AND amount),
    ADD CONSTRAINT only_paid_payments_are_refunded CHECK (refunded_amount = 0 OR status = 'succeeded');

CREATE TABLE refunds (
    id                     BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    idempotency_key        TEXT        NOT NULL UNIQUE,
    payment_id             BIGINT      NOT NULL REFERENCES payments (id),
    amount                 BIGINT      NOT NULL CHECK (amount > 0),
    reason                 TEXT        NOT NULL,
    status                 TEXT        NOT NULL CHECK (status IN ('pending', 'succeeded', 'failed')),
    failure_reason         TEXT,
    -- Merchant to held, when the refund is created.
    hold_transaction_id    BIGINT      UNIQUE REFERENCES ledger_transactions (id),
    -- Held to customer, when the bank approves.
    ledger_transaction_id  BIGINT      UNIQUE REFERENCES ledger_transactions (id),
    -- Held back to merchant, when the bank says no.
    release_transaction_id BIGINT      UNIQUE REFERENCES ledger_transactions (id),
    bank_transfer_id       TEXT,
    workflow_started_at    TIMESTAMPTZ,
    created_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT refund_succeeded_means_money_moved CHECK ((status = 'succeeded') = (ledger_transaction_id IS NOT NULL)),
    CONSTRAINT refund_failed_means_reason_given CHECK ((status = 'failed') = (failure_reason IS NOT NULL)),
    CONSTRAINT refund_failed_returns_held_money CHECK (
        (status = 'failed' AND hold_transaction_id IS NOT NULL) = (release_transaction_id IS NOT NULL))
);

CREATE INDEX refunds_payment_idx ON refunds (payment_id);

-- Finds refunds whose workflow was never started, for example after a crash.
CREATE INDEX refunds_not_started_idx ON refunds (created_at)
    WHERE status = 'pending' AND workflow_started_at IS NULL;
