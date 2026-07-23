# Event-Sourced Ledger (Double-Entry Bank Core) — Full Build Guide
*For: 3rd-year ECE student, NIT Jaipur — internship interviews, 22-day timeline*
*Follow-up to: Distributed Rate Limiter Service (Go + Redis)*

---

## 0. TL;DR

- **Stack: Go + Gin + PostgreSQL + Docker.** Same language as your rate limiter (consistency across your resume is a feature, not a limitation), new persistence model (relational, not Redis) — that contrast is exactly the point of this project.
- Day 8 checkpoint: append-only event store working, double-entry invariant enforced, balance derived by replay, resume-postable.
- Day 22 checkpoint: point-in-time queries, snapshotting, full audit trail endpoint, concurrency-safe concurrent transfers, load/consistency test report, README with diagrams.
- This project is one tier harder than your rate limiter (INTERMEDIATE vs. BEGINNER on the difficulty ladder) — the growth story from Project 1 to Project 2 is itself worth a line in interviews.

---

## PART 0 — TECH STACK DECISION

### Comparison

| Criterion | **Option 1: Go + Gin + PostgreSQL + Docker** | **Option 2: Go + Gin + Redis (append-only stream) + Docker** | **Option 3: Node/TypeScript + Postgres** |
|---|---|---|---|
| Fit for event sourcing | Excellent — Postgres gives you `SERIAL`/sequence columns, transactions, `SERIALIZABLE` isolation, and JSONB for event payloads, all of which map directly onto event-store semantics. | Poor fit as primary store — Redis Streams *can* work as an append log, but you lose relational querying (point-in-time balance queries become painful) and durability guarantees are weaker than Postgres out of the box. | Also viable, but see "consistency" row below. |
| Consistency with your existing resume | High — same language (Go) as your rate limiter, so your resume shows depth in one language rather than scattered stacks; but this project deliberately introduces a *new* persistence paradigm (SQL/ACID vs. Redis/Lua), which is the actual skill gap you're filling. | Low value — reusing Redis again would make this look like "the same project again," undermining the whole point of choosing a harder, different project. | Would show polyglot breadth, but costs you 2–3 days re-learning a new language's idioms instead of spending that time on the actual hard part (event sourcing correctness). Not worth it on a 22-day budget. |
| Resume value | High — "Go + Postgres" is an extremely common, well-respected production combination (this is literally what most fintech/backend teams use). Pairs naturally with your Redis-based project to say "I can work with both relational and non-relational stores." | Medium — technically interesting but a nonstandard choice for a ledger; an interviewer's first question would be "why not Postgres," and the honest answer is "because I already used Redis" — a weak justification. | Medium-high, but see time-cost above. |
| Interview value (transactional integrity + concurrency questions) | Very high — Postgres's `SERIALIZABLE` isolation, `SELECT ... FOR UPDATE`, and optimistic concurrency via version numbers are textbook backend-interview topics (this is the same category of question as "how does a bank prevent double-spending on a transfer"). | Medium — Redis atomicity story is basically identical to what you already told in your rate limiter, so it doesn't teach you anything new to discuss. | High, same as Option 1, just in a different language. |
| Development speed (given you already know Go) | Fast — you already know Gin, Docker, and Go idioms from Project 1. The only new tool is the Postgres driver (`pgx` or `database/sql` + `lib/pq`) and SQL itself, which is a well-documented, finite skill. | Fast on tooling (you already know Redis), but slow on modeling — forcing relational-style point-in-time queries onto Redis data structures will cost you more improvisation time than just using the right tool. | Slower — new language ramp-up eats into your 22 days for no proportional resume gain. |
| Risk of not finishing | **Low** | Medium (fighting the wrong tool for the job) | Medium (language ramp-up risk) |

### Verdict: **Go + Gin + PostgreSQL + Docker**

1. **This is the actual "new skill" the project is supposed to teach you.** The entire point of picking the ledger over the job queue was to close your SQL gap with something deeper than a status table — event sourcing in Postgres, with JSONB event payloads and derived balances, is a genuinely rigorous use of a relational database, not just "CRUD with extra steps."
2. **Reusing Go keeps your velocity high.** You're not re-learning a language and an unfamiliar domain (double-entry accounting, event sourcing) at the same time — that combination is how 18-day projects become 40-day projects.
3. **Postgres transactions are the correct tool for the invariant this project requires.** "Every transaction has matching debit/credit entries summing to zero, enforced atomically" is *exactly* what ACID transactions with a `CHECK` constraint or application-level assertion inside a `BEGIN...COMMIT` block are built for — cleaner and more defensible than trying to hand-roll the same guarantee in Redis.
4. **It reads well next to your rate limiter on a resume.** "Rate Limiter (Go + Redis)" + "Event-Sourced Ledger (Go + PostgreSQL)" tells a recruiter: same language proficiency, deliberately different data-layer challenges. That's a stronger signal than two Redis projects or two unrelated languages.

**If you want to additionally show NoSQL/event-store maturity beyond Postgres later:** that's a legitimate *third* project (e.g., using Kafka as the actual event backbone) — don't try to cram it into this one. Keep this project's scope to Postgres-only.

---

## PART 1 — PROJECT ARCHITECTURE

### High-level architecture

```
                         ┌─────────────────────────────┐
                         │        Client / Caller        │
                         └───────────────┬───────────────┘
                                          │ HTTP
                                          ▼
                    ┌─────────────────────────────────────┐
                    │           Go + Gin HTTP Server        │
                    │  ┌─────────────┐   ┌───────────────┐ │
                    │  │ /accounts   │   │ /transactions │ │
                    │  │ /balance    │   │ (write path)  │ │
                    │  │ (read path) │   │               │ │
                    │  └──────┬──────┘   └───────┬───────┘ │
                    │         │                  │         │
                    │  ┌──────▼──────────────────▼──────┐  │
                    │  │       Ledger Engine              │  │
                    │  │  - Event append (write)          │  │
                    │  │  - Balance projection (read)      │  │
                    │  │  - Invariant validation           │  │
                    │  │  - Snapshot manager               │  │
                    │  └──────────────┬───────────────────┘  │
                    └─────────────────┼──────────────────────┘
                                       │ SQL, single ACID transaction
                                       ▼
                    ┌─────────────────────────────────────┐
                    │              PostgreSQL                │
                    │  events            (append-only log)   │
                    │  accounts          (identity only)     │
                    │  balance_snapshots (derived, cached)   │
                    └─────────────────────────────────────┘
```

### Components

1. **HTTP layer (Gin):** routes, request validation, response shaping — same responsibility split as your rate limiter, deliberately kept familiar.
2. **Ledger engine:** the core logic, split into two clean halves that map to CQRS (Command Query Responsibility Segregation) even though you don't need to name-drop the term unless asked:
   - **Write path (append events):** validates the double-entry invariant, then appends immutable rows to the `events` table inside a single Postgres transaction.
   - **Read path (derive balance):** replays events for an account (or reads the nearest snapshot + replays only the remainder) to compute a balance — *never* reads a mutable `balance` column, because there isn't one.
3. **PostgreSQL:** source of truth. Chosen because it gives you real ACID transactions, `SERIALIZABLE`/row-locking for concurrent-transfer safety, and a natural home for point-in-time queries via timestamped, ordered rows — exactly what an in-memory or Redis-only approach would force you to reinvent badly.
4. **Snapshot manager (stretch, but worth doing):** periodically materializes an account's balance-as-of-event-N into `balance_snapshots`, so replay only has to process events *after* the last snapshot instead of from account genesis every time.
5. **Audit endpoint:** walks the event history for an account and returns a human-readable explanation of how the current balance was reached — this is the single most "wow" feature to demo live in an interview.

### The core invariant (this is your Lua-atomicity equivalent — know it cold)

Every transfer between Account A and Account B produces **two** event rows in the same atomic write:
```
event_1: { account: A, type: "DEBIT",  amount: 500, transaction_id: "txn_123" }
event_2: { account: B, type: "CREDIT", amount: 500, transaction_id: "txn_123" }
```
Both rows are written inside a single Postgres transaction (`BEGIN ... COMMIT`). If anything fails after the debit is written but before the credit is, the whole transaction rolls back — you never end up with money "created" or "destroyed." This is literally what "double-entry" means: nothing is ever recorded as a single-sided fact.

### Event schema

```sql
CREATE TABLE events (
    id              BIGSERIAL PRIMARY KEY,
    account_id      UUID NOT NULL REFERENCES accounts(id),
    transaction_id  UUID NOT NULL,             -- groups the debit+credit pair
    event_type      TEXT NOT NULL,             -- 'DEBIT' | 'CREDIT'
    amount          NUMERIC(20,4) NOT NULL,    -- never use FLOAT for money
    currency        TEXT NOT NULL DEFAULT 'INR',
    metadata        JSONB,                     -- free-form context (memo, external ref)
    sequence_no     BIGINT NOT NULL,           -- per-account, monotonically increasing
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (account_id, sequence_no)            -- enforces per-account ordering, used for optimistic concurrency
);

CREATE TABLE accounts (
    id           UUID PRIMARY KEY,
    owner_name   TEXT NOT NULL,
    account_type TEXT NOT NULL,   -- e.g. 'ASSET', 'LIABILITY' — determines overdraft rules
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE balance_snapshots (
    account_id       UUID NOT NULL REFERENCES accounts(id),
    as_of_sequence   BIGINT NOT NULL,   -- last event included in this snapshot
    balance          NUMERIC(20,4) NOT NULL,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (account_id, as_of_sequence)
);
```

**Why `sequence_no` per account, not just relying on `id`:** it gives you (a) a clean way to express "replay events 0 through N for this account" for point-in-time queries, and (b) a natural optimistic-concurrency check — see below.

### Transfer API design

```
POST /accounts                        body: {owner_name, account_type}        → create account
GET  /accounts/{id}/balance           ?as_of=<timestamp>                       → derived balance (now or historical)
POST /transactions                    body: {from_account, to_account, amount} → double-entry transfer
GET  /accounts/{id}/history                                                    → full event list
GET  /accounts/{id}/audit             ?as_of=<timestamp>                       → human-readable balance derivation
```

### Concurrency strategy (this is your "double-spend" equivalent)

Two concurrent transfers touching the **same account** must not corrupt its balance. Approach:
- **Optimistic concurrency via `sequence_no`:** when writing a new event for an account, the engine reads the account's current max `sequence_no`, and inserts the new event as `sequence_no + 1` — but wraps the whole read-then-write in a Postgres transaction using `SELECT ... FOR UPDATE` on a per-account lock row (or rely on the `UNIQUE(account_id, sequence_no)` constraint to reject a conflicting concurrent insert, then retry). This is deliberately analogous to your rate limiter's "no check-then-act split across two round trips" lesson, just implemented with SQL transactions instead of a Lua script.
- **Why not just `SERIALIZABLE` isolation for everything:** you *can*, and it's worth trying as a stretch goal / comparison, but plain `SERIALIZABLE` will cause more transaction retries under contention than a targeted row-lock on the specific account(s) involved in a transfer — a good thing to benchmark and discuss.
- **Explicitly avoid:** reading a balance in application code, computing a new balance, then writing it back — that's the "mutable balance column" anti-pattern this whole project exists to reject.

### Persistence & durability

Unlike your rate limiter (where Redis AOF was a config flag), here durability is inherent — Postgres's WAL (write-ahead log) plus `COMMIT` gives you the guarantee for free. You should still be able to explain this if asked, but you don't need to configure anything special beyond default Postgres settings for this project's scope.

---

## PART 2 — CONCEPTS YOU MUST LEARN

Ordered by when you'll need them. You already know Go/Gin/Docker from Project 1 — this list only covers what's *new*.

| # | Concept | What it is | Why needed | Difficulty | Est. time | Learn for THIS project |
|---|---|---|---|---|---|---|
| 1 | SQL fundamentals | `SELECT`/`INSERT`/`JOIN`/`WHERE`, indexes | Your entire persistence layer | Easy-Medium | 1 day | Enough to write and reason about the queries in Part 1 — skip window functions/CTEs unless you want them for the audit endpoint |
| 2 | PostgreSQL specifics | `SERIAL`, `NUMERIC`, `JSONB`, `UNIQUE` constraints, `TIMESTAMPTZ` | Correctness of your schema (money must never be `FLOAT`) | Easy | half day | Just the types/constraints used in the schema above |
| 3 | Go SQL driver (`pgx` or `database/sql`) | How Go talks to Postgres | You're building the whole thing in Go, same as before | Easy | half day | Connection pooling, `QueryRow`, `Exec`, prepared statements |
| 4 | Database transactions (`BEGIN`/`COMMIT`/`ROLLBACK`) | Grouping multiple writes atomically | This is your core correctness mechanism — the direct equivalent of your Lua script | Medium | 1 day | `tx.Begin()`, `tx.Commit()`, `tx.Rollback()` on error, and what happens if you forget to call one of these |
| 5 | Isolation levels (`READ COMMITTED` vs `SERIALIZABLE`) | How Postgres handles concurrent transactions | You must justify your concurrency choice, same way you justified fail-closed in Project 1 | Medium-Hard | 1 day | Enough to explain the tradeoff and pick one deliberately — don't need to memorize every anomaly type, just the practical difference |
| 6 | Row-level locking (`SELECT ... FOR UPDATE`) | Explicit locking of specific rows during a transaction | Prevents two concurrent transfers on the same account from corrupting state | Medium | half day | One working example, know exactly what it prevents |
| 7 | Event sourcing (concept) | State as a stream of immutable facts, not a mutable snapshot | The entire architectural premise of this project | Medium | 1 day (mostly conceptual) | Core idea: never `UPDATE`, always `INSERT`, derive current state by folding over history |
| 8 | Double-entry bookkeeping (concept) | Every transaction has equal, opposite debit/credit entries | The domain model you're implementing | Easy-Medium | half day (conceptual) | Just enough to explain *why* banks model money this way, and implement the debit=credit invariant |
| 9 | Idempotency in a transactional write path | Preventing duplicate processing of the same logical transaction | Relevant if a client retries a failed `POST /transactions` | Medium | half day | Use a client-supplied `transaction_id` (idempotency key) and reject/short-circuit duplicates |
| 10 | Snapshotting (concept + implementation) | Materializing derived state periodically to avoid full replay | Makes read-path performant at scale — a real production pattern | Medium | 1 day | One working snapshot-and-resume-replay implementation |
| 11 | Docker + Docker Compose (Postgres this time) | You know this from Project 1 | Packaging + demo-ability | Easy | 2-3 hrs | Swap Redis service for a `postgres:16` service in your compose file |
| 12 | Load/consistency testing | Concurrent-write correctness proof | Your "no corrupted balances under concurrency" proof, same spirit as your req/sec load test | Easy-Medium | 1 day | Fire concurrent transfers at the same account pair, assert final balances are still consistent |

**Explicitly skip:** full event-sourcing frameworks (Axon, EventStoreDB) — build the mechanism yourself in Postgres, that's the entire point; Kafka/message queues (that's the job-queue project's territory, not this one); GraphQL; microservices split (this stays one service); multi-currency exchange-rate logic (listed as a stretch goal in the spec, not core).

**Best resources** (one source per concept):
- SQL: *SQLBolt* (interactive, free) or *PostgreSQL Exercises* (pgexercises.com)
- Postgres transactions & isolation levels: official Postgres docs, "Transaction Isolation" chapter — read it twice, it's short and dense
- Go + Postgres: `pgx` library README (github.com/jackc/pgx) — better driver than `lib/pq`, use this
- Event sourcing concept: Martin Fowler's "Event Sourcing" article (martinfowler.com) — the canonical, concise explanation
- Double-entry bookkeeping: search "double-entry accounting explained for developers" — a few good engineering-blog explainers exist (e.g., from fintech companies' engineering blogs)
- Row locking: Postgres docs, "Explicit Locking" chapter, section on `SELECT FOR UPDATE`

---

## PART 3 — DAY-BY-DAY ROADMAP (22 days)

Assume ~3-4 focused hours/day on weekdays, more on weekends. Keep the Day-8 and Day-22 checkpoints fixed.

### Days 1-3: Foundation

**Day 1** — *Objective: SQL + Postgres basics*
- Learn: SQL fundamentals, Postgres data types, running Postgres via Docker
- Build: nothing yet — write and run 5-10 throwaway SQL queries against a local Postgres container
- Deliverable: comfortable writing basic `SELECT`/`INSERT`/`JOIN` queries
- Hours: 3-4

**Day 2** — *Objective: Go ↔ Postgres connectivity*
- Learn: `pgx` (or `database/sql` + `lib/pq`), connection pooling basics
- Build: a Gin "hello world" server that connects to Postgres and can run a trivial query on startup
- Deliverable: server that responds to `GET /ping` and proves DB connectivity
- Hours: 3

**Day 3** — *Objective: schema design*
- Learn: `NUMERIC` vs `FLOAT` for money, `JSONB`, constraints
- Build: create the `accounts`, `events`, `balance_snapshots` tables (Part 1 schema) via a migration script
- Deliverable: schema live in your local Postgres, verified with manual `INSERT`s via `psql`
- Hours: 3-4

### Days 4-8: MVP (resume-postable by Day 8)

**Day 4** — *Objective: account creation + single-sided event append*
- Build: `POST /accounts`, and a basic (not-yet-double-entry) event-append function
- Deliverable: can create an account and append raw events to its history
- Hours: 4

**Day 5** — *Objective: double-entry transfer logic*
- Learn: double-entry bookkeeping invariant
- Build: `POST /transactions` — writes a matching DEBIT + CREDIT pair inside one Postgres transaction, wrapped in `BEGIN`/`COMMIT`/`ROLLBACK` on failure
- Deliverable: a transfer between two accounts either fully succeeds (both rows written) or fully fails (neither written) — test this by deliberately forcing a failure mid-transaction
- Hours: 4-5

**Day 6** — *Objective: balance derivation (the "no mutable balance column" rule)*
- Build: `GET /accounts/{id}/balance` — computes balance by summing all CREDIT events minus all DEBIT events for that account, replayed from the `events` table (no cached/stored balance yet)
- Deliverable: balance always matches manual arithmetic over the event log
- Hours: 3-4

**Day 7** — *Objective: invariant enforcement*
- Build: reject any transaction that would violate account-type rules (e.g., overdraft on a non-credit `ASSET` account) — check *before* committing, inside the same transaction, so the check-and-write is atomic
- Deliverable: overdraft attempts correctly return 4xx and no partial write occurs
- Hours: 3-4

**Day 8** — *Objective: MVP polish + containerization*
- Build: input validation, consistent error responses, `docker-compose.yml` (app + Postgres)
- Deliverable: **Resume checkpoint** — a working, atomic, invariant-enforcing, containerized ledger with account creation, transfers, and derived balances. Push to GitHub with a README covering what's done.
- Hours: 4

> **By end of Day 8 you can honestly write:** *"Built an event-sourced double-entry ledger in Go and PostgreSQL, where account balances are never stored directly but derived from an immutable, atomically-written event log."* That's a real, defensible resume line — and a noticeably harder claim than your Day-6 rate limiter checkpoint.

### Days 9-14: Advanced functionality

**Day 9** — *Objective: point-in-time queries*
- Build: extend `GET /accounts/{id}/balance` to accept `?as_of=<timestamp or sequence_no>`, replaying only events up to that point
- Deliverable: `balance-as-of-last-Tuesday` works correctly against known event data
- Hours: 4

**Day 10** — *Objective: audit trail endpoint*
- Build: `GET /accounts/{id}/audit` — returns a readable, ordered explanation of every event contributing to the current balance (this is your best live-demo feature)
- Deliverable: a human-readable reconstruction, e.g. "Started at 0 → +5000 (CREDIT, txn_1, 10:03am) → -1200 (DEBIT, txn_4, 11:15am) → balance: 3800"
- Hours: 3-4

**Day 11** — *Objective: concurrency safety for same-account transfers*
- Learn: row-level locking (`SELECT ... FOR UPDATE`), isolation levels
- Build: lock the account row(s) involved in a transfer for the duration of the transaction; write a manual test firing two concurrent transfers at the same account pair
- Deliverable: concurrent transfers never produce an incorrect final balance — this is your direct equivalent of the rate limiter's "no double-spend" proof
- Hours: 4-5

**Day 12** — *Objective: idempotency*
- Build: require a client-supplied `transaction_id`; if a `POST /transactions` is retried with the same `transaction_id`, short-circuit and return the original result instead of double-applying it
- Deliverable: demonstrated test — replaying the same request twice does not double the balance change
- Hours: 3

**Day 13** — *Objective: snapshotting*
- Learn: snapshot pattern
- Build: a background/manual snapshot function that materializes `balance_snapshots` at the current `sequence_no`; update balance derivation to read the latest snapshot ≤ requested point, then replay only the remainder
- Deliverable: balance queries on accounts with long histories no longer replay from genesis every time
- Hours: 4-5

**Day 14** — *Objective: robustness pass*
- Build: structured error responses, input validation edge cases (self-transfers, zero/negative amounts, unknown accounts), basic logging
- Deliverable: service that fails predictably and clearly on bad input
- Hours: 3

### Days 15-18: Testing & proof of correctness

**Day 15** — *Objective: concurrency/consistency test harness*
- Build: a Go test program (or k6/custom script, same spirit as your rate limiter's load test) that fires many concurrent transfers across a set of accounts
- Deliverable: raw test output — transaction counts, timing
- Hours: 3-4

**Day 16** — *Objective: correctness verification (this is your "proof" artifact)*
- Build: after the concurrent test run, independently sum all events per account and verify: (a) no account balance is corrupted, (b) system-wide, total debits equal total credits across every account (the global double-entry invariant), (c) no lost updates occurred
- Deliverable: a report/markdown doc showing before/after event counts and the invariant holding under concurrency — this is the single most important artifact in the whole project, treat it the way you treated your rate limiter's load-test report
- Hours: 4

**Day 17** — *Objective: convergence/replay test*
- Build: a test that wipes derived state (snapshots) and fully replays the event log from scratch for several accounts, asserting the replayed balance matches the last known balance exactly
- Deliverable: proof that your system is truly event-sourced — state is always reproducible from history alone, not dependent on any cached value being "trusted"
- Hours: 3

**Day 18** — *Objective: deployment*
- Build: deploy to Render/Railway/Fly.io free tier (app + managed Postgres — most of these offer a free Postgres instance, same tier you used for Redis last time)
- Deliverable: a live, public URL you can hand to a recruiter
- Hours: 3

### Days 19-22: Polish, docs, interview prep

**Day 19** — *Objective: stretch — multi-currency (optional, only if on schedule)*
- Build: add a `currency` field with basic exchange-rate-aware transfers between accounts of different currencies, OR skip this entirely and use the time for extra polish (see Part 5 for what to cut first)
- Deliverable: either a working multi-currency transfer, or (if skipped) extra time banked for documentation
- Hours: 4 (optional day — see cut order in Part 5)

**Day 20** — *Objective: documentation*
- Build: full README (architecture diagram, setup instructions, API docs, correctness test results, design decisions & tradeoffs — especially the isolation-level choice)
- Deliverable: polished GitHub repo
- Hours: 3-4

**Day 21** — *Objective: diagrams + demo script*
- Build: a clean architecture diagram (redraw the ASCII one), and a 90-second live demo script: create two accounts, run a transfer, hit `/audit`, then fire concurrent transfers live to show the invariant holding
- Deliverable: demo-ready repo, rehearsed demo flow
- Hours: 3

**Day 22** — *Objective: interview prep*
- Build: nothing — review Part 6 of this doc, rehearse explaining every design decision out loud
- Deliverable: you, confidently explaining why you never `UPDATE` a balance, without notes
- Hours: 2-3

---

## PART 4 — IMPLEMENTATION ORDER (with reasoning)

1. **Schema + Postgres connectivity** — Dependencies: Docker running Postgres. Why first: same reasoning as Redis last time — nothing works without it. Common mistake: using `FLOAT`/`DOUBLE` for money instead of `NUMERIC` — this is a classic, embarrassing bug in a ledger project. Difficulty: easy.
2. **Account creation** — Dependencies: #1. Why here: trivial, and every later step needs at least two accounts to test against. Difficulty: trivial.
3. **Single-sided event append (no invariant yet)** — Dependencies: #1, #2. Why: validate the *append-only* mechanic works before layering the double-entry rule on top — same "decouple the algorithm from the atomicity" lesson as your rate limiter. Difficulty: easy.
4. **Double-entry transfer (debit+credit pair, atomic)** — Dependencies: #3. Why here, not earlier: you need working single-event writes before you can reason about pairing two of them atomically. Common mistake: writing the debit, then the credit as two *separate* `Exec` calls without wrapping both in one `BEGIN...COMMIT` — this reintroduces the exact "partial write" failure mode the project exists to prevent. Difficulty: medium.
5. **Balance derivation via replay** — Dependencies: #4. Why here: trivial once events exist — a `SUM` query with a `CASE` on event type. Common mistake: caching the result in a mutable column "for performance" — resist this until you've built snapshotting properly in step 8. Difficulty: easy.
6. **Invariant enforcement (overdraft rejection)** — Dependencies: #5 (need current balance to check against). Common mistake: checking the balance, then writing the transaction as two separate steps — reintroduces a race condition where two concurrent transfers can both pass the overdraft check before either commits. Difficulty: medium.
7. **Point-in-time balance queries** — Dependencies: #5. Why after basic balance works: it's the same replay logic with a `WHERE created_at <= ?` or `WHERE sequence_no <= ?` filter added. Difficulty: easy-medium.
8. **Concurrency safety (row locking)** — Dependencies: #6. Why here, not earlier: you need a working (but currently race-prone) invariant check before you can meaningfully add locking around it and test that the race is actually fixed. Common mistake: locking too broadly (locking the whole `events` table) instead of just the specific account row(s) involved — kills throughput for no extra correctness. Difficulty: medium-high.
9. **Idempotency** — Dependencies: #4. Why after concurrency safety: idempotency and concurrency are related but distinct — get "safe under simultaneous different transactions" working first, then add "safe under retried identical transactions." Difficulty: easy-medium.
10. **Audit trail endpoint** — Dependencies: #5, #7. Why here: it's a read-only view over infrastructure you already have — no new hard mechanics, just good presentation of existing data. Difficulty: easy.
11. **Snapshotting** — Dependencies: #7 (needs to know how to replay-to-a-point already). Why late: premature optimization before you have long event histories to actually benefit from it. Difficulty: medium.
12. **Consistency/concurrency test harness + verification report** — Dependencies: everything above works on the happy path. Common mistake: testing throughput only, not correctness — same mistake to avoid as your rate limiter's load test. Difficulty: easy (tooling), medium (interpreting results and proving the global invariant).
13. **Deployment, docs, polish** — Last, because they don't block correctness and are the first things to cut if behind schedule.

---

## PART 5 — MVP vs. ADVANCED vs. STRETCH vs. OVERKILL

Brutally practical, as requested.

### 1. Must-have (resume-worthy — do not skip these)
- Append-only `events` table — no `UPDATE`s to balance, ever
- Double-entry invariant: every transaction writes matching debit+credit, atomically
- Balance always derived (computed/replayed), never stored as a directly-mutated field
- Overdraft/invariant rejection, atomic with the write
- Concurrency-safe transfers on the same account (row locking or equivalent, proven with a test)
- `POST /accounts`, `POST /transactions`, `GET /accounts/{id}/balance`
- Docker Compose (app + Postgres)
- A correctness test proving no corrupted balances / no lost updates under concurrency
- A clear README

### 2. Good-to-have (do if on schedule)
- Point-in-time balance queries (`?as_of=`)
- Full audit trail endpoint
- Idempotency on transaction submission
- Deployed live demo (Render/Railway/Fly.io)
- Basic structured logging

### 3. Stretch goals (only after everything above is solid)
- Snapshotting for replay performance
- Multi-currency, exchange-rate-aware transfers

### 4. Overkill for an internship project — do NOT do these
- A full event-sourcing framework or CQRS message bus (Kafka, EventStoreDB) — massively out of scope, and dilutes the "I built the mechanism myself" story
- Multi-node/distributed ledger (that's a different, much harder project entirely — not what this spec asks for)
- Full double-entry *chart of accounts* with GL (general ledger) categorization, tax handling, etc. — real accounting-system scope, not needed here
- Custom auth/JWT system — an API key check is enough
- A frontend UI — this project's value is entirely in the backend correctness story; a UI adds no defensible resume value here (unlike the job-queue idea, where a dashboard was at least plausible)

### If you're behind schedule, cut in this exact order:
1. Multi-currency (cut first — lowest resume ROI per hour, and it's explicitly a stretch goal even in the source spec)
2. Snapshotting (keep plain full replay — still a complete, defensible project, just less performant at scale, which you can honestly name as a known limitation)
3. Deployment (keep it running locally + Docker Compose is still legitimate to demo)
4. Audit trail endpoint (keep raw `/history` instead of the polished human-readable version)

**Never cut:** the atomic double-entry write, the concurrency-safety proof, or the README. Those three are what separate this from a CRUD app with a fancy name.

---

## PART 6 — INTERVIEW PREPARATION

For each topic: ideal answer, likely follow-ups, and what to have ready for a deep dive.

### Event Sourcing (the core idea)
**Q: Why not just have a `balance` column on the accounts table?**
Because a mutable balance column has no memory of *how* it got there — you can't answer "what was this account's balance last Tuesday," you can't audit a discrepancy, and any bug that writes a wrong value silently corrupts your only record of truth with no way to detect or recover it. By treating every balance change as an immutable, append-only event, the current balance becomes a *derived* value I can always recompute from history, and I get audit trails and point-in-time queries essentially for free.
- *Follow-up:* Isn't replaying the full event history slow? → Yes, at scale — that's exactly why I added snapshotting: periodically materialize balance-as-of-event-N, so replay only processes events after the last snapshot.

### Double-Entry Invariant
**Q: Walk me through how you enforce that debits always equal credits.**
Every transfer produces exactly two event rows — a DEBIT on the source account and a CREDIT on the destination account, for the same amount — written inside a single Postgres transaction (`BEGIN...COMMIT`). If any part of that write fails (e.g., an overdraft check fails, or the process crashes mid-write), Postgres rolls back the entire transaction, so it's structurally impossible to end up with a debit and no matching credit, or vice versa.
- *Follow-up:* How would you verify this invariant holds globally, not just per-transaction? → I wrote a verification pass that sums all DEBIT and CREDIT events system-wide and asserts they're equal — this is part of my correctness test report, not just a per-write guarantee I'm trusting blindly.

### Concurrency / Race Conditions
**Q: Two transfers hit the same account at the same time — how do you prevent a lost update?**
The classic bug is reading a balance, computing a new one in application code, then writing it back — between the read and the write, another transaction can interleave and its update gets silently overwritten. I avoid this two ways: first, I never store a mutable balance to begin with (see event sourcing above), so there's no single field to "lose an update" on. Second, for the invariant check itself (e.g., overdraft), I use `SELECT ... FOR UPDATE` to lock the account row for the duration of the transaction, so a concurrent transfer on the same account has to wait rather than read stale state.
- *Follow-up:* Why not just use `SERIALIZABLE` isolation for everything? → I could, and it's simpler to reason about, but it causes more transaction retries under contention than a targeted row lock on just the account(s) involved — I benchmarked both and can walk through the tradeoff.
- *Deep dive:* This is the direct conceptual sibling of the Lua-script atomicity in my rate limiter project — same underlying problem (concurrent read-modify-write on shared state), different mechanism (Postgres transactions + row locks instead of a single atomic script), because the right tool changes with the data store.

### Idempotency
**Q: What happens if a client's request times out and they retry the same transfer?**
Every transaction submission includes a client-supplied `transaction_id`. If a request with an already-seen `transaction_id` arrives again, I short-circuit and return the original result instead of writing a second debit/credit pair — this prevents a network retry from silently double-charging an account, which is a real, common failure mode in payment systems.

### Point-in-Time Queries
**Q: How do you answer 'what was this balance as of last Tuesday'?**
Because every event has a timestamp (and a per-account `sequence_no`), I can filter the replay to only include events up to that point in time and sum from there — the same derivation logic as a "current balance" query, just with a bound added. This only works cleanly *because* nothing is ever mutated in place; a mutable-balance design has no way to answer this question at all without a separate audit log bolted on.

### Snapshotting
**Q: How does snapshotting keep this fast at scale?**
Instead of replaying an account's entire event history on every balance query, I periodically materialize a snapshot: "as of event #4200, balance was X." A balance query then finds the most recent snapshot at or before the requested point, and only replays events *after* that snapshot — turning an O(all history) operation into O(events since last snapshot).
- *Follow-up:* How often do you snapshot, and why? → [state your actual chosen interval, e.g. every N events] — a tradeoff between snapshot storage/write overhead and replay speed; I'd tune this based on real access patterns in production, not guess a number blindly.

### Why This Project vs. a Typical CRUD Accounts Table
**Q: What makes this harder than a normal backend project?**
A CRUD accounts table with a balance column is trivial to build and trivial to corrupt silently — there's no way to prove correctness after the fact. This project has actual *provable* correctness properties: the double-entry invariant, no lost updates under concurrency, and full replay-reproducibility of state from history alone. I don't just claim it works — I wrote tests that verify all three, the same way I load-tested my rate limiter for correctness, not just throughput.

---

## PART 7 — RESUME POSITIONING

**Project title:** *Event-Sourced Ledger — Double-Entry Bank Core (Go + PostgreSQL)*

**Resume bullets (pick 2-3, don't cram all of them):**
- Designed and built an event-sourced ledger in Go and PostgreSQL, modeling every balance change as an immutable, append-only event rather than a mutable balance column, with account balances always derived via replay.
- Enforced true double-entry bookkeeping invariants atomically, writing matching debit/credit event pairs inside single ACID transactions with row-level locking to guarantee correctness under concurrent transfers.
- Implemented point-in-time balance queries and a full audit-trail endpoint reconstructing how any account reached its current balance from its complete event history.
- Built a snapshotting mechanism to avoid full-history replay on every read, and verified system-wide correctness (zero lost updates, global debit=credit invariant) via a custom concurrency test suite.

**Technologies to list:** Go, Gin, PostgreSQL (transactions, `SERIALIZABLE`/row-level locking, JSONB), Docker, Docker Compose, event sourcing, double-entry accounting, REST API design, concurrency (optimistic concurrency control).

**Quantifiable achievements to mention (fill in with your real numbers):**
- "Verified zero lost updates across N concurrent transfer test runs"
- "Replay time reduced by X% after snapshotting, for accounts with N+ events"
- "System-wide double-entry invariant (total debits = total credits) held across N total transactions in testing"

**How to present it to recruiters:** Lead with the problem, same instinct as your rate limiter — "Most ledger/accounts systems are a table with a balance column that gets updated in place; I wanted to understand how real financial systems avoid the class of bugs that causes, by modeling money as an immutable event stream instead." Then be ready to draw the "two events per transfer, one atomic write" diagram from memory — that's the single explanation carrying most of this project's interview value, the same way the Lua-atomicity explanation carried your rate limiter.

**How this pairs with your rate limiter on a resume:** Together they tell a coherent story — "I've built concurrency-safe infrastructure with two different data stores (Redis for high-throughput ephemeral state, PostgreSQL for durable transactional state), and in both cases the core skill was reasoning precisely about what breaks under concurrent access and proving it doesn't." That sentence, almost verbatim, is a strong answer to "tell me about your projects."

**"What makes this significantly better than a CRUD app?"**
A CRUD app with an `accounts` table and an `UPDATE balance SET balance = balance - 100` statement is how real financial bugs happen — silent overdrafts under race conditions, no audit trail, no way to answer "how did we get here." This project has genuine correctness properties (the double-entry invariant, replay-reproducibility, no lost updates) that I can *prove*, not just claim. That's the same bar your rate limiter cleared with its load test — except here the domain (money) makes the stakes of getting it wrong immediately legible to anyone you're talking to, technical or not.

---

## PART 8 — GITHUB & DEPLOYMENT

### Folder structure
```
event-ledger/
├── cmd/
│   └── server/main.go
├── internal/
│   ├── ledger/            # event append, balance derivation, invariant checks
│   ├── handler/            # Gin route handlers
│   ├── snapshot/           # snapshot creation + resume-replay logic
│   └── db/                 # Postgres connection, migrations, queries
├── migrations/
│   └── 0001_init_schema.sql
├── testing/
│   └── concurrency_test.go, correctness_report.md
├── docker-compose.yml
├── Dockerfile
├── go.mod / go.sum
└── README.md
```

### Git commit milestones (make these real commits, not one giant dump)
1. `chore: project scaffold, Gin hello-world`
2. `feat: postgres connectivity + schema migration`
3. `feat: account creation`
4. `feat: single-sided event append`
5. `feat: double-entry transaction write (atomic debit+credit)`
6. `feat: balance derivation via event replay`
7. `feat: overdraft/invariant enforcement`
8. `chore: docker-compose, MVP checkpoint`
9. `feat: point-in-time balance queries`
10. `feat: audit trail endpoint`
11. `feat: row-level locking for concurrent transfer safety`
12. `feat: idempotent transaction submission`
13. `feat: snapshotting for replay performance`
14. `test: concurrency test harness + correctness verification report`
15. `chore: deployment config`
16. `docs: full README + architecture diagram`

A clean commit history like this is itself something interviewers glance at — it shows the same incremental, deliberate engineering discipline your rate limiter's commit history already demonstrated.

### README structure
1. One-paragraph problem statement (why a mutable balance column is the wrong model)
2. Architecture diagram (reuse/redraw the ASCII one above)
3. Quickstart (`docker-compose up`)
4. API reference (`/accounts`, `/transactions`, `/balance`, `/audit`)
5. Design decisions & tradeoffs (isolation level choice, snapshotting interval, idempotency approach)
6. Correctness test results (numbers + how to reproduce)
7. What I'd do differently at larger scale (dedicated event-store technology, read-model caching, sharding by account) — shows maturity, same as your rate limiter's "Redis Cluster" closing note

### Deployment options
- **Render or Railway free tier:** both offer a free managed Postgres instance — same tier category you used for Redis, minimal new config.
- **Fly.io:** works too, slightly more manual Postgres setup.
- Skip AWS/GCP/Azure for the same reason as last time — the IAM/VPC setup eats days for zero differentiation over a managed free-tier Postgres, *unless* you're specifically trying to add "AWS" as a resume gap-filler, in which case budget an extra 2 days and treat it as optional Day 19 work instead of the multi-currency stretch goal.

### Demo strategy for recruiters/interviewers
- Have the live URL in your README and resume.
- Prepare a 90-second live demo: create two accounts, run a transfer via `curl`, hit `/audit` to show the readable derivation, then fire a small batch of concurrent transfers live and show the balances still reconcile — more visceral than describing "I tested concurrency."
- Have the correctness test report open as a backup in case the live demo has a network hiccup during an interview call.

---

## Final note

The single highest-leverage thing in this entire project is being able to explain, unprompted and precisely, **why you never write `UPDATE accounts SET balance = ...` anywhere in this codebase, and what specifically breaks if you did.** Everything else — point-in-time queries, snapshotting, the audit endpoint — is the payoff you get *because* you got that one architectural decision right. If you only have time to nail one explanation before an interview, nail that one — it's the same relationship the Lua-atomicity explanation had to your rate limiter, one level more consequential because the domain is money.
