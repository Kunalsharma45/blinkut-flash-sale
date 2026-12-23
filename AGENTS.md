# Blinkut Flash Sale - agent rules
Read docs/SPEC.md fully before planning or coding. It is the source of truth.

Non-negotiable
1. Never oversell. PostgreSQL is the only authority on stock. Redis may reject early, never grant stock.
2. Never change the public contract in SPEC section 4 (paths, fields, status codes).
3. No dual writes. State change and event go in one DB transaction (outbox).
4. Every consumer, webhook and mutating endpoint is idempotent.
5. No network calls inside a database transaction.
6. A service never reads another service's database.
7. No fake results. Never write load numbers, screenshots or "tests pass" without running them.
8. No stubs or TODOs presented as finished work.
9. Check current official docs before using a library API. Pin versions.
10. No secrets in git. Use .env and keep .env.example updated.

Working style
- Plan first and wait for approval. One phase at a time.
- Write the failing test before fixing a concurrency or saga bug.
- After each phase: run all tests, update docs, commit with a clear message.
- Record every guess in docs/ASSUMPTIONS.md. If a guess could break the contract, ask me.
- Explain key design choices in docs/DECISIONS.md in plain English, so I can defend them.
