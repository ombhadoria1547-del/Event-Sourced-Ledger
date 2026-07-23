# 🚀 Event-Sourced Ledger Project Tracker (v1)

----

# 📌 PROJECT CHARTER

## Project Title

**Event-Sourced Ledger (Double-Entry Bank Core)**
(Go + PostgreSQL)

---

## Project Goal

Build a production-style backend systems project that models money as an immutable, append-only event stream rather than a mutable balance column, enforcing true double-entry bookkeeping invariants atomically under concurrent access.

The project should demonstrate:

* Backend Development
* REST API Design
* PostgreSQL / Relational Data Modeling
* ACID Transactions & Isolation Levels
* Concurrency Handling (Row-Level Locking)
* Event Sourcing
* Double-Entry Accounting Invariants
* Idempotency Design
* Docker Containerization
* Correctness / Concurrency Testing
* Deployment
* Technical Documentation

---

## Why This Project Exists

A CRUD `accounts` table with a mutable `balance` column is how amateurs model money and how silent corruption bugs happen.

This project focuses on:

* Immutable State (Event Sourcing)
* Transactional Integrity
* Domain Invariants
* Concurrency Correctness
* Point-in-Time Reconstruction

The objective is not simply to implement a ledger.

The objective is to understand how real financial systems avoid the class of bugs a mutable-balance design invites, and to *prove* correctness rather than assume it.

---

## Why Go + Gin + PostgreSQL + Docker

### Go

Chosen because:

* Already proven in the Rate Limiter project — reused deliberately for consistency
* Excellent concurrency model
* Minimal boilerplate

### Gin

Chosen because:

* Already known from the Rate Limiter project
* Fast setup, no new web-layer learning curve required

### PostgreSQL

Chosen because:

* True ACID transactions
* Row-level locking (`SELECT ... FOR UPDATE`)
* `NUMERIC` type for exact money arithmetic
* `JSONB` for flexible event metadata
* The correct tool for relational, invariant-heavy modeling — deliberately *not* Redis again

### Docker

Chosen because:

* Consistent environments
* Easy deployment
* Same workflow already proven on the Rate Limiter project

---

## Resume Target

By completion, this project should sit alongside the Rate Limiter as a second major backend project, showing range across data stores (Redis vs. PostgreSQL) while keeping the same language and concurrency-correctness rigor.

Expected Resume Bullet:

> Designed and built an event-sourced double-entry ledger in Go and PostgreSQL, modeling every balance change as an immutable event, enforcing atomic double-entry invariants under concurrent access, with point-in-time balance queries and a full audit trail.

---

## MVP Checkpoint (Day 8)

By Day 8 the project should support:

* Account Creation
* Append-Only Event Log
* Double-Entry Transaction Write (Atomic Debit + Credit)
* Balance Derivation via Replay
* Overdraft / Invariant Enforcement
* Docker Compose (App + PostgreSQL)

At this point the project becomes resume-worthy.

---

## Final Checkpoint (Day 22)

Project should include:

* Point-in-Time Balance Queries
* Full Audit Trail Endpoint
* Row-Level Locking for Concurrent Transfer Safety
* Idempotent Transaction Submission
* Snapshotting
* Concurrency/Correctness Test Suite
* Deployment
* Documentation
* Interview Preparation

---

# 🏗️ SYSTEM ARCHITECTURE

## High Level Flow

Client

↓

HTTP Request

↓

Gin Server

↓

Ledger Engine (Write Path: Event Append / Read Path: Balance Derivation)

↓

PostgreSQL

↓

Balance / ALLOW / REJECT Response

---

## Core Components

### HTTP Layer

Responsibilities:

* Routes
* Validation
* JSON Responses

Endpoints:

```text
/accounts
/transactions
/accounts/{id}/balance
/accounts/{id}/history
/accounts/{id}/audit
```

Status:

⬜ Pending

---

### Ledger Engine

Responsibilities:

* Event Append (Write Path)
* Balance Derivation via Replay (Read Path)
* Double-Entry Invariant Validation
* Snapshot Management

Must remain independent from HTTP layer.

Status:

⬜ Pending

---

### PostgreSQL

Responsibilities:

* Append-Only Event Log (`events`)
* Account Identity (`accounts`)
* Derived Balance Cache (`balance_snapshots`)
* Source of Truth

Status:

⬜ Pending

---

### Transaction & Locking Layer

Responsibilities:

* Atomic Debit + Credit Writes
* Row-Level Locking
* Race Condition Prevention

Most important technical concept in the entire project — direct sibling to the Lua-atomicity mechanism in the Rate Limiter project.

Status:

⬜ Pending

---

### Correctness Testing Layer

Responsibilities:

* Concurrency Validation
* Global Invariant Verification (Total Debits = Total Credits)
* Replay/Convergence Validation

Status:

⬜ Pending

---

# 🗺️ MASTER ROADMAP

---

## Phase 1 — Foundations

### SQL & PostgreSQL Fundamentals

Objectives:

* SQL Basics (SELECT / INSERT / JOIN / WHERE)
* Postgres Data Types (NUMERIC, JSONB, TIMESTAMPTZ)
* Constraints (UNIQUE, PRIMARY KEY, FOREIGN KEY)
* Running Postgres via Docker

Deliverable:

Comfortable writing and reasoning about basic SQL queries.

Status:

⬜ Pending

---

### Go ↔ PostgreSQL Connectivity

Objectives:

* `pgx` (or `database/sql` + `lib/pq`)
* Connection Pooling
* Query / Exec Basics

Deliverable:

```text
GET /ping
```
(with proven DB connectivity)

Status:

⬜ Pending

---

### Schema Design

Objectives:

* `accounts` Table
* `events` Table (Append-Only)
* `balance_snapshots` Table
* Money as `NUMERIC`, Never `FLOAT`

Deliverable:

Schema live in local PostgreSQL, verified via manual inserts.

Status:

⬜ Pending

---

# ⚙️ Phase 2 — MVP Development

Goal:

Build first resume-worthy version.

---

### Account Creation

Objectives:

* `POST /accounts`

Deliverable:

Working account creation.

Status:

⬜ Pending

---

### Single-Sided Event Append

Objectives:

* Basic Append-Only Write (Pre-Invariant)

Deliverable:

Events appendable to an account's history.

Status:

⬜ Pending

---

### Double-Entry Transaction Write

Objectives:

* Matching Debit + Credit Pair
* Atomic Write (`BEGIN` / `COMMIT` / `ROLLBACK`)

Deliverable:

`POST /transactions` — fully succeeds or fully fails, never partial.

Status:

⬜ Pending

---

### Balance Derivation

Objectives:

* Replay Events
* Sum Credits Minus Debits
* No Mutable Balance Column

Deliverable:

`GET /accounts/{id}/balance` matches manual arithmetic over the event log.

Status:

⬜ Pending

---

### Invariant Enforcement

Objectives:

* Overdraft Rejection
* Atomic Check-and-Write

Deliverable:

Invalid transactions correctly rejected with no partial write.

Status:

⬜ Pending

---

### MVP Completion

Requirements:

* Account Creation
* Append-Only Event Log
* Atomic Double-Entry Write
* Balance Derivation
* Invariant Enforcement
* Docker Compose (App + Postgres)

Deliverable:

Resume-Ready MVP

Status:

⬜ Pending

---

# 🚀 Phase 3 — Advanced Features

### Point-in-Time Balance Queries

Objectives:

* `?as_of=` Query Parameter
* Bounded Replay

Status:

⬜ Pending

---

### Audit Trail Endpoint

Objectives:

* Human-Readable Balance Derivation
* Full Event Walkthrough

Deliverable:

```text
GET /accounts/{id}/audit
```

Status:

⬜ Pending

---

### Concurrency Safety (Row-Level Locking)

Objectives:

* `SELECT ... FOR UPDATE`
* Isolation Level Decision
* Concurrent Same-Account Transfer Test

Status:

⬜ Pending

---

### Idempotency

Objectives:

* Client-Supplied `transaction_id`
* Duplicate Submission Short-Circuit

Status:

⬜ Pending

---

### Snapshotting

Objectives:

* Periodic Balance Materialization
* Replay-From-Snapshot Instead of Genesis

Status:

⬜ Pending

---

### Robustness

Objectives:

* Input Validation (Self-Transfers, Zero/Negative Amounts, Unknown Accounts)
* Structured Error Responses
* Basic Logging

Status:

⬜ Pending

---

# 📊 Phase 4 — Validation

### Concurrency Test Harness

Objectives:

* Concurrent Transfers on Same Account Pair
* Raw Test Output (Counts, Timing)

Status:

⬜ Pending

---

### Correctness Verification

Objectives:

* No Corrupted Balances
* Global Invariant: Total Debits = Total Credits
* No Lost Updates

Status:

⬜ Pending

---

### Replay / Convergence Test

Objectives:

* Wipe Derived State
* Full Replay From Event Log
* Assert Match With Last Known Balance

Status:

⬜ Pending

---

# 🌍 Phase 5 — Deployment

Objectives:

* Public URL
* Managed PostgreSQL
* Production Verification

Potential Platforms:

* Render
* Railway
* Fly.io

Status:

⬜ Pending

---

# 📚 Phase 6 — Documentation & Interview Preparation

### Documentation

Deliverables:

* README
* Architecture Diagram
* API Documentation
* Correctness Test Results
* Design Decisions & Tradeoffs

Status:

⬜ Pending

---

### Interview Preparation

Objectives:

* Explain Event Sourcing Rationale
* Explain Double-Entry Invariant Enforcement
* Explain Concurrency/Locking Strategy
* Explain Idempotency Approach
* Explain Snapshotting

Status:

⬜ Pending

---

# 🎯 CURRENT MILESTONE

## Phase 1 — Foundations: SQL & PostgreSQL Fundamentals

Objectives:

* SQL Basics
* Postgres Data Types
* Constraints
* Running Postgres via Docker

Target:

Comfortable writing and reasoning about basic SQL queries before any Go code is written.

Deliverable:

5–10 manually run, understood SQL queries against a local Postgres container.

Completion Criteria:

* Postgres running locally via Docker
* Able to write `SELECT` / `INSERT` / `JOIN` / `WHERE` without reference material
* Understand why `NUMERIC` is used instead of `FLOAT` for money

Status:

⬜ Pending

---

# 📈 RESUME READINESS TRACKER

```text
Foundation
░░░░░░░░░░ 0%

Backend Basics (Go ↔ Postgres)
░░░░░░░░░░ 0%

Ledger Core (MVP)
░░░░░░░░░░ 0%

Advanced Features
░░░░░░░░░░ 0%

Validation (Concurrency & Correctness)
░░░░░░░░░░ 0%

Deployment
░░░░░░░░░░ 0%

Documentation
░░░░░░░░░░ 0%
```

Current Estimated Progress:

~0%

Note: Project not yet started. No commits, no schema, no journal entries. Next up: Phase 1 — Foundations, starting with SQL & PostgreSQL fundamentals (Day 1 of the roadmap).

---

# 📝 PROJECT JOURNAL

No entries yet. First entry will be logged after Day 1 (SQL + Postgres basics).

---

# 📝 PROJECT JOURNAL TEMPLATE

For every study/build session:

Date:

Hours Spent:

Topics Learned:

Files Created:

Files Modified:

Problems Faced:

Key Learnings:

Next Objective:

Git Commit Created:

Yes / No

---

# 🤖 ASSISTANT CONTINUATION PROTOCOL

Whenever this file is loaded into a new chat:

1. Read roadmap file first (`event-sourced-ledger-roadmap.md`).
2. Read this progress file second.
3. Sync roadmap and progress.
4. Identify current milestone.
5. Continue from next unfinished task.
6. Recommend any new files/folders required.
7. Update workspace structure if necessary.
8. Ensure Git workflow is being followed.
9. Update completed milestones.
10. Maintain roadmap alignment.
11. Treat this file as the authoritative source of project progress.

This document is the single source of truth for the entire project lifecycle.
