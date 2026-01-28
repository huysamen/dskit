# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

**dskit** is a Go library providing a type-safe abstraction layer over Google Cloud Datastore. It uses Go generics to provide strongly-typed CRUD operations, transaction support, query building, and aggregations.

Module: `github.com/huysamen/dskit`

## Build and Development Commands

```bash
# Generate mocks for testing (uses mockgen)
task mock

# Standard Go commands
go build ./...
go test ./...
go test -v -run TestName ./...  # Run single test
```

## Architecture

### Core Interfaces

Three main interfaces form the abstraction layer:

1. **Client** (`client.go`) - Wraps `*datastore.Client`, provides transaction factory
2. **Transaction** (`transaction.go`) - Wraps `*datastore.Transaction` with commit/rollback
3. **Repo[E]** (`repo.go`) - Generic CRUD repository for entity type E (alias: `CRUD[E]`)

### Package Structure

- Root package (`dskit`) - High-level interfaces and repository implementation
- `query/` - Low-level datastore operations (create, read, update, delete, query, aggregation)
- `mock/` - Generated mocks for all interfaces

### Dual Operation Pattern

Every repository operation has two variants:
- Context-based: `Create()`, `Read()`, `Update()`, `Delete()`, `List()`
- Transaction-based: `CreateTxn()`, `ReadTxn()`, `UpdateTxn()`, `DeleteTxn()`, `ListTxn()`

### Client Initialization

`NewClient(ctx, databaseID, options...)` auto-detects configuration:
- Uses `GCP_PROJECT_ID` env var, or fetches from GCP metadata service
- Supports emulator via `DATASTORE_EMULATOR_HOST` (falls back to `DATASTORE_PROJECT_ID`)
- Supports `GOOGLE_APPLICATION_CREDENTIALS` for custom credentials

### Repository Usage

```go
repo := dskit.NewCRUDRepo[MyEntity](client, "EntityKind")
```

### Error Handling Convention

- `Read()` returns `(nil, nil)` for non-existent entities (not `datastore.ErrNoSuchEntity`)
- Transaction errors are aggregated with `errors.Join()` when rollback also fails

### Query Package (`query/`)

Contains validation guards (`guard.go`) that validate inputs before operations:
- `requiresClient()`, `requiresKey()`, `requiresEntity()`, `requiresTransaction()`, etc.

Supports aggregations: `Count()`, `Sum()`, `Average()`, projections via `Generator[T]`, and cursor/offset pagination.
