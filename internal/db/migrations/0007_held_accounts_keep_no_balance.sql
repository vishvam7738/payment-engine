-- Every payment updated the balance of the same held account, so payments waited
-- in line for that one row. Nobody needs that balance at once, so it is no longer
-- stored. The account's entries still say how much it holds.
ALTER TABLE accounts ADD COLUMN keeps_balance BOOLEAN NOT NULL DEFAULT TRUE;
UPDATE accounts SET keeps_balance = FALSE, balance = 0 WHERE code IN ('payments_held', 'refunds_held');
ALTER TABLE accounts ADD CONSTRAINT no_balance_is_kept CHECK (keeps_balance OR balance = 0);
