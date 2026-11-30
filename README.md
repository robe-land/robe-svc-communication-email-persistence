# Robe Service: Communication Email Persistence

This independently deployable service consumes normalized
`communication.email.retrieved` events and persists email content in a
service-owned PostgreSQL 17 schema.

Email bodies, addresses, subjects, and opaque account-generation identifiers
are sensitive data. Automated tests use synthetic content only. Live Gmail
acceptance is an explicit opt-in operation and must use isolated, ephemeral
broker and database resources. Never log email content, credentials, or
provider identifiers.

## Development

Create a Python virtual environment and install the test extra:

```sh
python3 -m venv .venv
. .venv/bin/activate
pip install -e '.[test]'
```

Run local verification with `./scripts/verify`.

## Ownership and deployment

The service owns its schema, migrations, runtime role, and email projections.
It connects to the existing PostgreSQL infrastructure through injected
connection settings; it does not provision a database or share a schema with
another service. Its deployment can be rolled out independently of the Gmail
retrieval producer.

Disconnecting a provider or deleting a provider-side message does not delete a
persisted copy. Account-generation erasure deletes its email data and
dependent event records while retaining a replay fence. Cross-reauthorization
identity grouping, retention automation, account-management UI, additional
providers, classification, tagging, and production backup infrastructure are
outside this increment.

Email reads are not exposed by the event-ingestion API. Database migrations
use an owner role; the consumer runtime uses a separate least-privilege role.
Database recovery must not restore pre-erasure email data without applying
erasure decisions before consumer processing resumes. Until a separately
reviewed recovery mechanism exists, do not restore a snapshot that could
predate an erasure.
