# Payment engine

[![Tests](https://github.com/vishvam7738/payment-engine/actions/workflows/tests.yml/badge.svg)](https://github.com/vishvam7738/payment-engine/actions/workflows/tests.yml)

A Go service that moves fake money between accounts without losing it or
charging twice, even when a server is killed in the middle of a payment.

Every push runs all the tests, including the ones that kill the worker. Click the
badge and open the latest run to see the crash demo's output.

Built with Go, PostgreSQL, Temporal, gRPC, Prometheus and Grafana. Work in progress.

```
            hold money                 ask the bank
Client ──► API ──► PostgreSQL    Temporal ──► Worker ──► Fake bank (gRPC)
            └────── start workflow ──┘            │
                                                  ├──► pay the merchant,
                                                  │    or return the money
                                                  └──► tell the merchant
                                                       (signed webhook)

Once a day: compare every payment with the bank's own statement
```

## Run it

Needs Go and Docker. Uses ports 5440, 7243, 8085, 8088, 8243 and 50061. The
demos also use 8086, 8087 and 50062, and the dashboards 3005 and 9095.

```
make up          # start PostgreSQL and Temporal
make migrate     # create the tables
make run         # start the API, the worker and the fake bank
```

Then, in another terminal:

```
make demo           # send one payment 50 times and see it charged once
make demo-crash     # kill the worker in the middle of 20 payments
make demo-refunds   # refund one payment 20 times at once, with the shop offline
make demo-reconcile # plant five mistakes in the books and find them
make dashboards     # start Prometheus and Grafana
make test           # run every test
```

See every payment's workflow at http://127.0.0.1:8243, and the dashboard at
http://127.0.0.1:3005.

## API

Amounts are whole paise: `49900` is ₹499.

| Request | What it does |
|---|---|
| `POST /v1/accounts` | Open an account: `name`, `opening_balance` |
| `GET /v1/accounts/{id}` | Show an account and its balance |
| `POST /v1/payments` | Pay: `customer_id`, `merchant_id`, `amount`, `description` |
| `GET /v1/payments/{id}` | Show a payment, with `refunded_amount` |
| `POST /v1/payments/{id}/refunds` | Refund all or part of it: `amount`, `reason` |
| `GET /v1/refunds/{id}` | Show a refund |
| `PUT /v1/accounts/{id}/webhook` | Set where to send a merchant's messages: `url`. Returns the signing secret once |

```
curl -X POST http://127.0.0.1:8085/v1/payments \
  -H 'Idempotency-Key: order-1001' \
  -d '{"customer_id":2,"merchant_id":3,"amount":49900,"description":"One book"}'
```

| Status | Meaning |
|---|---|
| 202 | Pending: the money is held and the bank is deciding |
| 200 | Paid, or refunded |
| 402 | Payment failed: not enough money, or the bank said no |
| 409 | Refund failed: more than is left, not paid yet, the merchant has too little money, or the bank said no |
| 400 / 404 | Bad request / account, payment or refund not found |
| 422 | The key was already used for a different request |
| 500 / 503 | Unknown result: retry with the same key |

There is no login yet, so the API only listens on this machine.

Payments and refunds need an `Idempotency-Key`. A new one is pending. To see the
result, get it again, send the same request with the same key, or set a webhook.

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

## How refunds stay within the payment

A refund works like a payment in the other direction: hold the merchant's money,
ask the bank, then pay the customer or return the money. It uses the same workflow
steps, so it survives a crash in the same way.

The new problem is several refunds at once. If 20 requests each read "₹499 left",
all 20 would be allowed. So each payment has a `refunded_amount`, and a refund:

1. Locks the payment row, so refunds of one payment happen one at a time.
2. Checks that the amount still fits.
3. Holds the money and raises `refunded_amount`, in the same transaction.

**Why count refunds that are still in progress?** The bank may approve them. If they
did not count, a second refund could be allowed in the meantime. If the bank says
no, the amount goes down again and can be refunded with a new key.

**What if the code had a bug?** The database also refuses a `refunded_amount` above
the payment.

**Why is a refused refund saved?** For the same reason as a failed payment. The
caller was told no, so a late retry with the same key must not refund anyway.

## How merchants are told

When a payment or refund ends, the merchant's server gets a message:

```
POST /webhooks
Webhook-Id: evt_42
Webhook-Timestamp: 1798550000
Webhook-Signature: v1,K5oZfzN95Z9UVu1EsfQmfVNQhnkZ2pj9o9NDN/H/pI4=

{"type":"refund.succeeded","timestamp":"...","data":{"id":7,"payment_id":3,"amount":10000,...}}
```

The types are `payment.succeeded`, `payment.failed`, `refund.succeeded` and
`refund.failed`. Any 2xx answer means the message arrived. Otherwise it is sent
again after about 1 second, then 2, 4 and so on up to an hour, for 3 days.

**How does a crash not lose the message?** It is saved in the same database
transaction as the result, and sent afterwards. Sending it first could announce a
payment that was never saved. Saving first and then sending from memory could forget
it. This is called the outbox pattern.

**Can a message arrive twice?** Yes, if the merchant's answer got lost. `Webhook-Id`
is the same every time, so the merchant can skip repeats. Messages can also arrive
out of order.

**How does the merchant know it is real?** Every message is signed with a secret that
only the two sides know. The signature covers the ID, the time and the body, and
messages older than 5 minutes are refused, so a recorded one cannot be used later. It
follows [Standard Webhooks](https://www.standardwebhooks.com), which has ready-made
libraries for checking it.

**How do several workers share the messages?** Each takes one with
`FOR UPDATE SKIP LOCKED` and moves its next attempt 30 seconds ahead. No lock is held
while talking to the merchant, and if the worker dies, another one sends it after that.

**Why not use Temporal here too?** A payment has several steps to remember. A message
has one, so a table is enough.

## How mistakes are found

The rest of this file is about preventing mistakes. Reconciliation assumes one got
through anyway: a bug, a person editing the database, or the bank being wrong.

Once a day, the worker asks the bank for its statement and compares every transfer
with our records. It also checks our own books. `make reconcile` does it now.

| Problem | Meaning |
|---|---|
| `unknown_to_us` | The bank made a transfer we have no record of |
| `unknown_to_bank` | We finished a payment the bank has no record of |
| `sent_twice` | The bank made two transfers for one payment |
| `result_differs` | One side says it worked, the other says it did not |
| `amount_differs` | The amounts are not the same |
| `still_pending` | The bank decided over 5 minutes ago, but we have not finished |
| `wrong_balance` | A balance is not the total of the account's entries |
| `wrong_held_total` | Held money is not the total of what is pending |
| `wrong_refund_total` | `refunded_amount` is not the total of the refunds |

A mismatch stays open until a later check no longer finds it.

**Why not fix them automatically?** The check knows that two records differ, not which
one is right. Guessing would turn a visible problem into a hidden one.

**How can it compare while payments keep changing?** By reading in the right order:

- We save a payment before asking the bank. So if our side is read after the
  statement, every transfer on it must already be here.
- A payment can only be missing from the statement if it finished before the
  statement was requested. Later ones are left for the next check.

A test runs this check over and over while payments are being made, and any false
alarm fails it.

**What if the statement is cut off halfway?** The other half would look missing. gRPC
says whether the stream ended properly. If it did not, nothing is saved and the check
is tried again.

**How far back does it look?** Far enough to cover everything that finished since the
last check, however old it is, and every open mismatch.

## What is measured

`make dashboards` shows, among other things:

- **Mismatches**, which should always be 0
- **Oldest wait**, which grows if payments get stuck for any reason
- **Results per second**, and why payments failed
- **Response time** as p50 and p99, because an average hides slow requests

Numbers that must be right, such as mismatches and pending payments, are read from the
database. The rest are counted in memory, so a crash can lose a few.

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
- The daily check reads every payment and ledger entry. That is fine for thousands of
  payments. Millions would need totals saved per day.
- Nobody is called when something is wrong. The dashboard only shows it.
- The dashboards read numbers from programs outside Docker, which works on a Mac. On
  Linux, set `ADDR` and `METRICS_ADDR` to an address that Docker can reach.
- Webhooks can be sent to any address, including ones inside a private network. That
  must be blocked before anyone else can use the API.
- A merchant whose server hangs can keep all 8 senders busy for 15 seconds at a time,
  which delays messages to others.
- The fake bank keeps its records in the same PostgreSQL server, in its own schema.
  The engine never reads them. It asks for a statement over gRPC. Only the tests and
  demos touch them directly.

## Roadmap

- [x] Week 1: accounts and double-entry ledger
- [x] Week 2: payment API with idempotency keys
- [x] Week 3: fake bank and Temporal workflow
- [x] Week 4: refunds and signed webhooks
- [x] Week 5: reconciliation and dashboards
- [ ] Week 6: load test, docs and demo
