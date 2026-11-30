# Robe Service: Communication Email Persistence

<p align="center">
  <img src=".github/assets/brand-banner.svg" alt="Email persistence - a shared service for transactional persistence of normalized email events" width="100%" />
</p>

<p align="center">
  <img src=".github/assets/brand-icon.svg" alt="" width="34" height="34" />
  <strong>Shared Services</strong>
</p>

[![License](https://img.shields.io/github/license/robe-land/robe-svc-communication-email-persistence)](LICENSE)
[![CI](https://github.com/robe-land/robe-svc-communication-email-persistence/actions/workflows/ci.yml/badge.svg)](https://github.com/robe-land/robe-svc-communication-email-persistence/actions/workflows/ci.yml)
[![Python 3.12+](https://img.shields.io/badge/Python-3.12%2B-0D9488)](pyproject.toml)
[![PostgreSQL 17](https://img.shields.io/badge/PostgreSQL-17-0D9488)](pyproject.toml)
[![Pub/Sub](https://img.shields.io/badge/Pub%2FSub-Google%20Cloud-0D9488)](pyproject.toml)

This independently deployable service consumes normalized
`communication.email.retrieved` events and persists email content in a
service-owned PostgreSQL 17 schema.

Email bodies, addresses, subjects, and opaque account-generation identifiers
are sensitive data. Automated tests use synthetic content only. Live Gmail
acceptance is an explicit opt-in operation and must use the dedicated
`robe-email-private` broker plus the service-owned schema and least-privilege
database roles. Never log email content, credentials, or provider identifiers.

**Explore:** [Implementation](src/) · [Migrations](src/robe_svc_communication_email_persistence/migrations/) · [Unit tests](tests/unit/) · [Ownership and deployment](#ownership-and-deployment) · [Local integration and acceptance](#local-integration-and-acceptance)

**Related repositories:** [Gmail retrieval service](https://github.com/robe-land/robe-svc-communication-email-gmail) · [Event platform](https://github.com/robe-land/robe-platform-event) · [Relational database design guidance](https://github.com/robe-land/robe-engineer/tree/develop/skills/adopted/relational-database-design) · [Branding guide](https://github.com/robe-land/.github/tree/main/branding)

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

The migration creates a non-login schema owner, a persistence-only consumer
role, and a separate erasure role that can execute only the generation
erasure function. The consumer has no delete permission and cannot execute
erasure. Its column-scoped read grants expose only identity and provenance
fields needed for deduplication and freshness; the consumer cannot read
persisted message content. Ingestion takes a shared transaction-scoped
generation fence; erasure takes its exclusive counterpart, creates a
tombstone even for a generation not yet seen, and deletes that generation's
emails and dependent receipts atomically. Per-email advisory locks serialize
competing projections without granting row-update access to the consumer.

Retrieved-event v2 uses SHA-256 over RFC 8785 canonical JSON to make exact
redelivery a no-op and reject conflicting reuse of an event ID. Freshness
uses producer completion time, then canonical event UUID order for ties.
Complete content and the latest retrieval outcome are separate projections:
a partial result can be retained as explicitly partial without replacing the
latest complete content. Receipt/projection changes commit together before
the Pub/Sub message is acknowledged.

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

## Local integration and acceptance

The compose file connects to the existing Platform PostgreSQL 17 service over
`robe-event-platform-dev` and to the Gmail service's dedicated emulator over
`robe-email-private`. It does not start or own PostgreSQL. First start the
Platform database and the Gmail service using their local development guides.
Create a local `.env` from `.env.example`, using the Platform admin password
and distinct generated passwords for the consumer and erasure roles. Then
start the persistence consumer:

```sh
docker compose up --build -d
```

`email-persistence-migrate` applies the checksummed schema migration;
`email-persistence-provision` creates the v2-filtered subscription and its
dead-letter resources; the worker starts after both complete. The database
schema remains service-owned even though it uses the shared development
PostgreSQL server.

Database integration tests use only generated synthetic events and require
the `DATABASE_MIGRATION_*`, `DATABASE_*`, `DATABASE_APP_PASSWORD`, and
`DATABASE_ERASURE_*` settings. After copying `.env.example` to `.env` and
starting the Platform database, run them with:

```sh
docker compose --profile test run --build --rm email-persistence-test
```

They cover exact redelivery, conflicting
event identity, concurrent/out-of-order updates, partial-content preservation,
same-email receipt provenance, and erasure fencing. Run them only against the
isolated development PostgreSQL instance; the regular `./scripts/verify`
remains synthetic-only.

The separate erasure operator takes a literal confirmation and the opaque
generation ID on standard input, not as command-line arguments. It prints only
a status. Use it only after confirming that the generation is the intended
target; erasure permanently fences that generation and cannot be undone by
reauthorizing the provider.

Real-Gmail acceptance is deliberately separate from automated tests. It must
run only after authorizing a fresh Gmail generation with the read-only CLI,
using the isolated Pub/Sub emulator and the service-owned schema. The final
erasure test permanently fences that generation and deletes its persisted
email data; reauthorization is required before further retrieval for that
account. Never run this acceptance against an account generation that already
has persisted data. Do not copy event payloads, database dumps, or message
content into logs or test output.
