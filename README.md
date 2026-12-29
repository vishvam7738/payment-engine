# Payment engine

A Go service that moves fake money between accounts without losing it or
charging twice, even when a server is killed in the middle of a payment.

Built with Go, PostgreSQL, Temporal and gRPC. Work in progress.

```
            hold money                 ask the bank
Client ──► API ──► PostgreSQL    Temporal ──► Worker ──► Fake bank (gRPC)
            └────── start workflow ──┘            │
                                                  └──► pay the merchant,
                                                       or return the money
```

## Run it

Needs Go and Docker. Uses ports 5440, 7243, 8085, 8243 and 50061.

```
make up          # start PostgreSQL and Temporal
make migrate     # create the tables
make run         # start the API, the worker and the fake bank
```

Then, in another terminal:

```
make demo        # send one payment 50 times and see it charged once
make demo-crash  # kill the worker in the middle of 20 payments
make test        # run every test
```

See every payment's workflow at http://127.0.0.1:8243.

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
| 202 | Pending: the money is held and the bank is deciding |
| 200 | Paid |
| 402 | Failed: not enough money, or the bank said no |
| 400 / 404 | Bad request / account or payment not found |
| 422 | The key was already used for a different payment |
| 500 / 503 | Unknown result: retry with the same key |

There is no login yet, so the API only listens on this machine.

A new payment is pending. To see the result, get the payment again, or send the
same request with the same key.

## How a payment survives a crash

| Step | Money moves | Payment |
|---|---|---|
| 1. The API saves the payment | customer → held | pending |
| 2. The worker asks the bank | | pending |
| 3a. The bank approves | held → merchant | succeeded |
| 3b. The bank declines | held → customer | failed |

Temporal remembers which steps are done. If the worker is killed, another one
carries on from the last finished step. The step that was cut off runs again, so
every step must be safe to repeat:

- **Asking the bank:** every attempt sends the same reference, and the bank moves
  money once per reference.
- **Moving the held money:** the payment is locked and its status checked first. If
  an earlier attempt already finished it, nothing happens.

`make demo-crash` shows this. It kills the worker with `kill -9`, usually while the
bank has approved payments that nobody heard about, then compares both books.

**Why is a timeout not a failure?** The bank may have moved the money and only the
reply got lost. Returning the money would then be wrong. The result is unknown, so
the worker keeps asking until the bank gives a real answer.

**Why hold the money first?** Otherwise the customer could spend it again while the
bank is deciding.

**Why not hold a database lock while asking the bank?** The bank can take seconds,
or be down for hours. Every other payment by that customer would be stuck.

**What if the API crashes after saving a payment but before starting its workflow?**
The payment row records whether its workflow was started. The worker looks for ones
that were missed and starts them. This also covers Temporal being down.

**What if something can never work?** If the bank rejects the request itself, the
workflow fails and shows up in Temporal. The payment stays pending with its money
held until a person looks at it.

## How double charges are prevented

If a request times out, the client cannot know whether it was charged. So every
payment needs an `Idempotency-Key`, and retrying with the same key is always safe:

1. Insert the payment. The database allows each key only once, so if 50 copies
   arrive together, one gets in and the rest wait for it to finish.
2. Hold the customer's money **in the same database transaction**. A crash leaves
   both or neither.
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

## Known limits

- Every payment locks the same held account for a moment, which will limit how many
  payments per second it can handle. Week 6 will measure this.
- The fake bank keeps its records in the same PostgreSQL server, in its own schema.
  The engine never reads them. Only the tests and demos do, to compare the books.

## Roadmap

- [x] Week 1: accounts and double-entry ledger
- [x] Week 2: payment API with idempotency keys
- [x] Week 3: fake bank and Temporal workflow
- [ ] Week 4: refunds and signed webhooks
- [ ] Week 5: reconciliation and dashboards
- [ ] Week 6: load test, docs and demo
