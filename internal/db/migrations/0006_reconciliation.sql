-- When the final result was saved. For rows that are already finished the exact
-- time is unknown, so this uses the closest one we have.
ALTER TABLE payments ADD COLUMN finished_at TIMESTAMPTZ;
ALTER TABLE refunds  ADD COLUMN finished_at TIMESTAMPTZ;
UPDATE payments SET finished_at = created_at WHERE status <> 'pending';
UPDATE refunds  SET finished_at = created_at WHERE status <> 'pending';
ALTER TABLE payments ADD CONSTRAINT finished_payment_has_a_time CHECK ((status = 'pending') = (finished_at IS NULL));
ALTER TABLE refunds  ADD CONSTRAINT finished_refund_has_a_time CHECK ((status = 'pending') = (finished_at IS NULL));

CREATE INDEX payments_pending_idx ON payments (created_at) WHERE status = 'pending';
CREATE INDEX refunds_pending_idx ON refunds (created_at) WHERE status = 'pending';

-- One row per completed check.
CREATE TABLE reconciliation_runs (
    id                BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    started_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    transfers_checked BIGINT      NOT NULL DEFAULT 0
);

-- Every problem the checks have found. It stays open until a later check no
-- longer finds it.
CREATE TABLE mismatches (
    id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kind          TEXT        NOT NULL,
    reference     TEXT        NOT NULL, -- for example payment-12 or account-3
    detail        TEXT        NOT NULL,
    -- When the bank transfer or payment was made. NULL for problems that are only
    -- in our own books. An open mismatch keeps later checks looking back this far.
    occurred_at   TIMESTAMPTZ,
    first_seen_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_run_id   BIGINT      NOT NULL REFERENCES reconciliation_runs (id),
    resolved_at   TIMESTAMPTZ,
    UNIQUE (kind, reference)
);

CREATE INDEX mismatches_open_idx ON mismatches (id) WHERE resolved_at IS NULL;
