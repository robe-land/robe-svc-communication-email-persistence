# Repository guidance

- Keep email persistence owned by this service and its PostgreSQL schema.
- Never log or export email bodies, headers, addresses, credentials, or
  provider account/message identifiers.
- Automated tests must use synthetic data. Live Gmail acceptance is manual,
  explicit, and isolated from shared brokers, Workbench, and CI.
- Preserve transactional event deduplication, account-generation fencing,
  same-email receipt provenance, and least-privilege database access.
- Use `./scripts/verify` for local verification.
