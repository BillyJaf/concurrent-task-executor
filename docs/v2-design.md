# Concurrent Task Executor — v2 Design

- **Status:** Draft
- **Target Version:** v2 (`v0.2.0` / `v2.0.0` — TBD)
- **Baseline:** Frozen v1 implementation ([`v0.1.0`](https://github.com/BillyJaf/concurrent-task-executor/releases/tag/v0.1.0))

---

## 1. Overview & Context

*Briefly describe what v2 is and why it exists. Note how v2 draws on and evolves the original frozen v1 (`v0.1.0`) bounded thread-pool design rather than starting from scratch.*

---

## 2. Goals

*What should be true when v2 is finished? (e.g., correctness guarantees, API ergonomics, idiomatic Rust polish, test coverage, documentation.)*

- [ ] TBD

---

## 3. Non-Goals

*What is explicitly out of scope for v2 (and potentially deferred to a future v3)?*

- TBD

---

## 4. Retrospective on v1 (`v0.1.0`)

### What Worked Well (Carry Forward)
*Core design choices and invariants from v1 worth preserving.*

- TBD

### Bugs, Gaps, & Limitations (Address in v2)
*Issues identified during the v1 code review.*

- TBD

---

## 5. Public API Design

### Crate, Package, & Module Structure
*Crate naming, re-exports, visibility, and module layout.*

### Construction & Configuration
*How callers construct an executor and what configuration invariants are enforced.*

### Task Submission & Backpressure
*Submission methods, receiver types (`&self` vs `&mut self`), and behavior when the bounded queue is full.*

### Task Return Values & Handles
*Fire-and-forget vs returning results/handles to callers.*

### Shutdown & `Drop` Semantics
*Explicit shutdown modes and cleanup behavior if an executor is dropped without explicit shutdown.*

### Error Handling
*Public error types, trait implementations (`Display`, `Error`, etc.), and error conditions.*

---

## 6. Concurrency & Internal Architecture

### Threading Model & Shared State
*Ownership boundaries, queue representation, and lifecycle state machine.*

### Synchronization & Invariants
*Locking discipline, condition variable usage, wakeup guarantees, and critical-section boundaries.*

### Panic Isolation & Lock Poisoning
*How worker threads and the executor behave when a user-submitted task panics.*

### Observability & Logging
*How internal events and queue metrics are exposed (or kept silent by default).*

---

## 7. Key Design Decisions & Tradeoffs

| Decision | Options Considered | Choice | Rationale |
| :--- | :--- | :--- | :--- |
| *TBD* | | | |

---

## 8. Testing & Verification Strategy

### Concurrency & Functional Tests
*How execution, ordering, backpressure, and shutdown modes will be verified deterministically.*

### Failure & Edge-Case Tests
*Panicking tasks, boundary capacities, drop safety, contention/stress tests.*

### Quality Gates & Tooling
*Formatting, lints, doc tests, CI, or concurrency checkers.*

---

## 9. Breaking Changes from v1 (`v0.1.0`)

*Summary of API or behavioral differences compared to the frozen v1 release.*

- TBD

---

## 10. Implementation Milestones

*Ordered, reviewable steps to build v2 incrementally.*

1. [ ] TBD

---

## 11. Open Questions

*Unresolved questions to settle during the conceptual refresher and v1 review.*

- TBD
