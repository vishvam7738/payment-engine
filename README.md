# Payment engine

A Go service that moves fake money between accounts without losing it or
charging twice, even when servers crash. Work in progress.

## Run it

Needs Go and Docker. PostgreSQL runs on port 5440.

```
make up       # start the database
make migrate  # create the tables
make run      # start the API on http://127.0.0.1:8085
```

Then, in another terminal:

```
make demo     # send one payment 50 times and see it charged once
make test     # run every test
```

## API

Amounts are whole paise: `49900` is ₹499.

| Request | What it does |
|---|---|
| `POST /v1/accounts` | Open an account: `name`, `opening_balance` |
| `GET /v1/accounts/{id}` | Show an account and its balance |
| `POST /v1/payments` | Pay: `customer_id`, `merchant_id`, `amount`, `description` |
| `GET /v1/payments/{id}` | Show a payment |

```
curl -X POST http://127.0.0.1:8085/v1/payments \
  -H 'Idempotency-Key: order-1001' \
  -d '{"customer_id":2,"merchant_id":3,"amount":49900,"description":"One book"}'
```

| Status | Meaning |
|---|---|
| 201 | Paid |
| 402 | Payment saved as failed: not enough money |
| 400 / 404 | Bad request / account or payment not found |
| 422 | The key was already used for a different payment |
| 500 / 503 | Unknown result: retry with the same key |

There is no login yet, so the API only listens on this machine.

## How double charges are prevented

If a request times out, the client cannot know whether it was charged. So every
payment needs an `Idempotency-Key`, and retrying with the same key is always safe:

1. Insert the payment. The database allows each key only once, so if 50 copies
   arrive together, one gets in and the rest wait for it to finish.
2. Move the money and save the result, **in the same database transaction**. A
   crash leaves both or neither.
3. The other 49 find the saved payment and return it. They move no money.

**Why not check whether the key exists first?** Two requests could both check, both
find nothing, and both charge. Only the database's unique rule is safe.

**Why is a failed payment final?** The caller was told it failed. If a late retry
charged the customer anyway, the caller could be paid twice for one order.

**Why `FOR NO KEY UPDATE` and not `FOR UPDATE`?** Inserting a payment takes a
shared lock on both accounts, because the payment points at them. `FOR UPDATE`
conflicts with that, so two payments between the same accounts could deadlock.

## How a transfer works

`Transfer` in `internal/ledger/ledger.go` does everything in one database
transaction, so a crash halfway through leaves no trace:

1. Lock both accounts, lower ID first.
2. Check that the sender has enough money.
3. Add two entries: `-amount` for the sender and `+amount` for the receiver.
4. Update both balances.

**Why check the balance after locking?** Two transfers could otherwise read the
same balance, both decide there is enough money, and spend it twice.

**Why lock the lower ID first?** If A pays B while B pays A, each could lock its
own account and wait forever for the other. A fixed order makes that impossible.

**Why keep a balance and the entries?** The entries are the source of truth. The
balance makes reads fast, and can always be checked against the entries.

## Rules

- Money is stored as whole paise, never decimals.
- The entries of every transaction add up to zero. The database enforces this.
- Entries are never edited or deleted. The database enforces this too.

## Roadmap

- [x] Week 1: accounts and double-entry ledger
- [x] Week 2: payment API with idempotency keys
- [ ] Week 3: fake bank and Temporal workflow
- [ ] Week 4: refunds and signed webhooks
- [ ] Week 5: reconciliation and dashboards
- [ ] Week 6: load test, docs and demo
