# Payment engine

[![Tests](https://github.com/vishvam7738/payment-engine/actions/workflows/tests.yml/badge.svg)](https://github.com/vishvam7738/payment-engine/actions/workflows/tests.yml)

A Go service that moves fake money between accounts without losing it or
charging twice, even when a server is killed in the middle of a payment.

On one laptop it handles 300 payments a second. It accepts 99% within 25 ms and finishes
half within 0.6 seconds, although the fake bank fails 3 in 10 calls on purpose. Every one
matches the bank's records afterwards. [How that was measured](#how-fast-it-is)

Built with Go, PostgreSQL, Temporal, gRPC, Prometheus and Grafana.

## What happens when a server is killed

`make demo-crash` sends 20 payments, then kills the worker with `kill -9`:

```
Killing the worker (kill -9)
  3 failed
  15 pending
  2 succeeded
  14 of the pending ones were already decided by the bank, and nobody heard the answer
Starting a new worker
  7 failed
  13 succeeded
Checking the books against the bank
  bank approved 13, we paid out 13
  customer 870000 + merchant 130000 = 1000000 paise (started with 1000000)
Compared 20 bank transfers. Mismatches: 0. Resolved since the last run: 0.
```

Every push runs this demo and all the tests, several of which kill the worker too.
Click the badge and open the latest run to see the output.

```
             hold the money
Client ──► API ──► PostgreSQL ──► Worker ──► Fake bank (gRPC)
                                  │    │
                  Temporal ◄──────┘    ├──► pay the merchant, or return the money
          remembers what is done       └──► tell the merchant (signed webhook)

Once a day: compare every payment with the bank's own statement
```

## Run it

Needs only Docker:

```
make start       # start everything
make demo        # send one payment 50 times and see it charged once
make load        # send 300 payments a second and measure them
make reconcile   # compare our books with the bank's now
make stop        # stop everything and keep the data
```

The dashboard is at http://127.0.0.1:3005, and Temporal's page with the running
workflows is at http://127.0.0.1:8243.

These also need Go. The demos start their own copy of the engine with an empty
database:

```
make demo-crash     # kill the worker in the middle of 20 payments
make demo-refunds   # refund one payment 20 times at once, with the shop offline
make demo-reconcile # plant five mistakes in the books and find them
make test           # run every test
```

To change the code, use `make up`, `make migrate` and `make run`. They run
PostgreSQL and Temporal in Docker and the rest outside it.

It uses ports 3005, 5440, 7243, 8085, 8243 and 9095. The demos also use 8086, 8087
and 50062, and `make run` uses 8088 and 50061.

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

Temporal remembers which payments are not finished. If it hears nothing from a worker
for 5 seconds, another one takes over. Steps may then run again, so every step must
be safe to repeat:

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

**What if Temporal is down?** The API does not talk to it. It only saves the payment,
and the worker looks for new ones and starts them. So payments are still accepted,
and wait in PostgreSQL until Temporal is back.

**What if something can never work?** If the bank rejects the request itself, the
workflow finishes the other payments of its group, then fails and shows up in Temporal.
The payment stays pending with its money held until a person looks at it.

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

![The dashboard during the load test](docs/dashboard.png)

The dashboard shows, among other things:

- **Mismatches**, which should always be 0
- **Oldest wait**, which grows if payments get stuck for any reason
- **Results per second**, and why payments failed
- **Response time** as p50 and p99, because an average hides slow requests

Numbers that must be right, such as mismatches and pending payments, are read from the
database. The rest are counted in memory, so a crash can lose a few.

## How fast it is

`make load` sends 300 payments a second for 30 seconds, waits until all are finished and
compares them with the bank. The first version (commit `9400273`) could not keep up with
100 a second:

| | First version, 100 a second | Now, 100 a second | Now, 300 a second |
|---|---|---|---|
| Accepted: half / 99% within | 1,478 ms / 2,007 ms | 1.7 ms / 115 ms | 1.1 ms / 25 ms |
| Finished: half / 99% within | 65 s / 121 s | 0.6 s / 5.4 s | 0.6 s / 5.4 s |
| Different from the bank's records | 0 | 0 | 0 |

Measured on an Apple M5 laptop with everything in Docker and empty databases. The first
two columns are runs of 20 seconds, which include the slow first moments after starting.
The last one is a run of 130 seconds, the slower of two. The 99% for finishing includes
payments whose bank answer got lost, which takes 2 seconds to notice each time.

Measuring showed five problems, one after the other:

| Problem | Fix |
|---|---|
| Every request waited until Temporal had saved a new workflow | The API only saves the payment. The worker starts the workflow |
| Every payment updated the balance of the same "held" account, so all of them waited for one row | That balance is no longer stored. The account's entries still say how much it holds |
| Temporal's development server waited for the disk on every write | It uses SQLite's write-ahead log |
| Temporal saved every step: 17 events per payment | The worker tries a step up to 3 times itself. Temporal takes over only if that fails |
| Every payment had its own workflow, and Temporal got slower as they added up: from 178 finished payments a second to 92 within two minutes | Payments that arrive together share a workflow, up to 50 of them. Each one still runs its own steps, so none waits for another |

**What limits it now?** The laptop, which also runs the databases and the load test. It
kept up with 500 a second in three runs of a minute, but fell behind in two of three longer
runs. Sent 1,000 a second, it finished 490 to 640, and the rest waited.

**What happens to payments that wait?** They stay in PostgreSQL. Customers wait longer,
but nothing is lost, and the API keeps accepting.

**Why not skip Temporal when all goes well?** The worker would then have to remember
what it was doing, which is the hard part that Temporal solves.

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

- All payments of one merchant update that merchant's balance, so they wait for each
  other for a moment. A very large merchant would need its balance split up.
- Changing a workflow's steps while payments are running needs Temporal's versioning,
  which this project does not use. Payments that were halfway must be restarted with
  `temporal workflow reset`, which is safe because every step can be repeated.
- The daily check reads every payment and ledger entry. That is fine for thousands of
  payments. Millions would need totals saved per day.
- Nobody is called when something is wrong. The dashboard only shows it.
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
- [x] Week 6: load test and one-command setup
