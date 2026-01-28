# API Reference

This document provides a complete API reference for all public types and functions in dskit.

## Table of Contents

- [Root Package (dskit)](#root-package-dskit)
  - [Client](#client)
  - [Transaction](#transaction)
  - [Repository Interfaces](#repository-interfaces)
  - [Errors](#errors)
- [Query Package](#query-package)
  - [Query Operations](#query-operations)
  - [Read Operations](#read-operations)
  - [Upsert Operations](#upsert-operations)
  - [Delete Operations](#delete-operations)
  - [Projection Operations](#projection-operations)
  - [Existence Operations](#existence-operations)
  - [Count Operations](#count-operations)
  - [Aggregation Operations](#aggregation-operations)
  - [Sum Operations](#sum-operations)
  - [Average Operations](#average-operations)
  - [Query Package Errors](#query-package-errors)

---

## Root Package (dskit)

### Client

The `Client` interface wraps the Google Cloud Datastore client and provides transaction support.

#### Interface Definition

```go
type Client interface {
    // Client returns the underlying datastore client
    Client() *datastore.Client

    // RunInTransaction executes the given function within a transaction.
    // If the function returns an error, the transaction is rolled back.
    // If rollback also fails, both errors are joined.
    RunInTransaction(ctx context.Context, f func(txn Transaction) error, opts ...datastore.TransactionOption) (*datastore.Commit, error)
}
```

#### NewClient

```go
func NewClient(ctx context.Context, databaseID string, options ...option.ClientOption) (Client, error)
```

Creates a new Client with automatic configuration detection.

**Parameters:**
- `ctx` - Context for the operation
- `databaseID` - The Datastore database ID (use empty string for default database)
- `options` - Optional Google API client options

**Configuration Sources:**
1. `GCP_PROJECT_ID` environment variable
2. GCP metadata service (when running on GCP)
3. `DATASTORE_EMULATOR_HOST` for emulator (with `DATASTORE_PROJECT_ID` fallback)
4. `GOOGLE_APPLICATION_CREDENTIALS` for custom credentials

**Returns:**
- `Client` - The configured client
- `error` - Error if configuration or connection fails

---

### Transaction

The `Transaction` interface wraps a Datastore transaction.

#### Interface Definition

```go
type Transaction interface {
    // Txn returns the underlying datastore transaction
    Txn() *datastore.Transaction

    // Commit commits the transaction
    Commit() (*datastore.Commit, error)

    // Rollback rolls back the transaction
    Rollback() error
}
```

#### NewTransaction

```go
func NewTransaction(tx *datastore.Transaction) Transaction
```

Creates a new Transaction wrapper.

**Parameters:**
- `tx` - The underlying datastore transaction

**Returns:**
- `Transaction` - The wrapped transaction

---

### Repository Interfaces

#### Repo[E any]

The main repository interface composing all functionality.

```go
type Repo[E any] interface {
    Client() Client
    KeyBuilder
    Reader[E]
    Writer[E]
    Lister[E]
    Projector[E]
    Checker[E]
    Aggregator[E]
}

// CRUD is an alias for Repo
type CRUD[E any] = Repo[E]
```

#### NewCRUDRepo

```go
func NewCRUDRepo[E any](client Client, kind string) Repo[E]
```

Creates a new generic CRUD repository.

**Type Parameters:**
- `E` - The entity type (must be a struct)

**Parameters:**
- `client` - The dskit Client
- `kind` - The Datastore kind name for this entity type

**Returns:**
- `Repo[E]` - The configured repository

---

#### KeyBuilder

```go
type KeyBuilder interface {
    // NewKey creates a name-based key
    NewKey(name string) *datastore.Key

    // NewKeyWithAncestor creates a name-based key with parent
    NewKeyWithAncestor(name string, ancestor *datastore.Key) *datastore.Key

    // NewIDKey creates an integer ID key
    NewIDKey(id int64) *datastore.Key

    // NewIDKeyWithAncestor creates an integer ID key with parent
    NewIDKeyWithAncestor(id int64, ancestor *datastore.Key) *datastore.Key

    // IncompleteKey creates a key with auto-generated ID
    IncompleteKey() *datastore.Key

    // IncompleteKeyWithAncestor creates an incomplete key with parent
    IncompleteKeyWithAncestor(ancestor *datastore.Key) *datastore.Key
}
```

---

#### Reader[E any]

```go
type Reader[E any] interface {
    // Read retrieves a single entity by key.
    // Returns (nil, nil) if the entity doesn't exist.
    Read(ctx context.Context, key *datastore.Key) (*E, error)

    // ReadTxn retrieves a single entity within a transaction.
    ReadTxn(txn Transaction, key *datastore.Key) (*E, error)

    // ReadMulti retrieves multiple entities by keys.
    // Non-existent entities are nil in the returned slice.
    ReadMulti(ctx context.Context, keys []*datastore.Key) ([]*E, error)

    // ReadMultiTxn retrieves multiple entities within a transaction.
    ReadMultiTxn(txn Transaction, keys []*datastore.Key) ([]*E, error)
}
```

---

#### Writer[E any]

```go
type Writer[E any] interface {
    // Upsert creates or updates an entity.
    // Returns the complete key (with ID if incomplete key was provided).
    Upsert(ctx context.Context, key *datastore.Key, entity *E) (*datastore.Key, error)

    // UpsertTxn creates or updates an entity within a transaction.
    // Returns a pending key (resolved on commit).
    UpsertTxn(txn Transaction, key *datastore.Key, entity *E) (*datastore.PendingKey, error)

    // UpsertMulti creates or updates multiple entities.
    UpsertMulti(ctx context.Context, keys []*datastore.Key, entities []*E) ([]*datastore.Key, error)

    // UpsertMultiTxn creates or updates multiple entities within a transaction.
    UpsertMultiTxn(txn Transaction, keys []*datastore.Key, entities []*E) ([]*datastore.PendingKey, error)

    // Delete removes an entity by key.
    Delete(ctx context.Context, key *datastore.Key) error

    // DeleteTxn removes an entity within a transaction.
    DeleteTxn(txn Transaction, key *datastore.Key) error

    // DeleteMulti removes multiple entities by keys.
    DeleteMulti(ctx context.Context, keys []*datastore.Key) error

    // DeleteMultiTxn removes multiple entities within a transaction.
    DeleteMultiTxn(txn Transaction, keys []*datastore.Key) error
}
```

---

#### Lister[E any]

```go
type Lister[E any] interface {
    // List retrieves entities with cursor-based pagination.
    // Pass nil ancestor to list all entities of this kind.
    // Pass nil cursor to start from the beginning.
    // Returns nil cursor when no more results.
    List(ctx context.Context, ancestor *datastore.Key, limit int, cursor *datastore.Cursor) ([]*E, *datastore.Cursor, error)

    // ListTxn retrieves entities with cursor pagination within a transaction.
    ListTxn(ctx context.Context, txn Transaction, ancestor *datastore.Key, limit int, cursor *datastore.Cursor) ([]*E, *datastore.Cursor, error)

    // ListPage retrieves entities with offset-based pagination.
    ListPage(ctx context.Context, ancestor *datastore.Key, limit, offset int) ([]*E, error)

    // ListPageTxn retrieves entities with offset pagination within a transaction.
    ListPageTxn(ctx context.Context, txn Transaction, ancestor *datastore.Key, limit, offset int) ([]*E, error)

    // ListKeys retrieves only keys with cursor pagination.
    ListKeys(ctx context.Context, ancestor *datastore.Key, limit int, cursor *datastore.Cursor) ([]*datastore.Key, *datastore.Cursor, error)

    // ListKeysTxn retrieves only keys within a transaction.
    ListKeysTxn(ctx context.Context, txn Transaction, ancestor *datastore.Key, limit int, cursor *datastore.Cursor) ([]*datastore.Key, *datastore.Cursor, error)

    // ListAll retrieves all entities under the ancestor.
    ListAll(ctx context.Context, ancestor *datastore.Key) ([]*E, error)

    // ListAllTxn retrieves all entities within a transaction.
    ListAllTxn(ctx context.Context, txn Transaction, ancestor *datastore.Key) ([]*E, error)

    // ListAllKeys retrieves all keys under the ancestor.
    ListAllKeys(ctx context.Context, ancestor *datastore.Key) ([]*datastore.Key, error)

    // ListAllKeysTxn retrieves all keys within a transaction.
    ListAllKeysTxn(ctx context.Context, txn Transaction, ancestor *datastore.Key) ([]*datastore.Key, error)
}
```

---

#### Projector[E any]

```go
type Projector[E any] interface {
    // ListProjection retrieves entities with only specified fields populated.
    ListProjection(ctx context.Context, ancestor *datastore.Key, limit int, cursor *datastore.Cursor, fields ...string) ([]*E, *datastore.Cursor, error)

    // ListProjectionTxn retrieves projections within a transaction.
    ListProjectionTxn(ctx context.Context, txn Transaction, ancestor *datastore.Key, limit int, cursor *datastore.Cursor, fields ...string) ([]*E, *datastore.Cursor, error)

    // ListPageProjection retrieves projections with offset pagination.
    ListPageProjection(ctx context.Context, ancestor *datastore.Key, limit, offset int, fields ...string) ([]*E, error)

    // ListPageProjectionTxn retrieves projections with offset within a transaction.
    ListPageProjectionTxn(ctx context.Context, txn Transaction, ancestor *datastore.Key, limit, offset int, fields ...string) ([]*E, error)

    // ListAllProjection retrieves all entities with only specified fields.
    ListAllProjection(ctx context.Context, ancestor *datastore.Key, fields ...string) ([]*E, error)

    // ListAllProjectionTxn retrieves all projections within a transaction.
    ListAllProjectionTxn(ctx context.Context, txn Transaction, ancestor *datastore.Key, fields ...string) ([]*E, error)
}
```

---

#### Checker[E any]

```go
type Checker[E any] interface {
    // Exists checks if an entity exists by key.
    Exists(ctx context.Context, key *datastore.Key) (bool, error)

    // ExistsTxn checks existence within a transaction.
    ExistsTxn(ctx context.Context, txn Transaction, key *datastore.Key) (bool, error)

    // ExistsForQuery checks if any entity matches the query.
    ExistsForQuery(ctx context.Context, query *datastore.Query) (bool, error)

    // ExistsForQueryTxn checks query existence within a transaction.
    ExistsForQueryTxn(ctx context.Context, txn Transaction, query *datastore.Query) (bool, error)

    // Count returns the total count of entities under the ancestor.
    Count(ctx context.Context, ancestor *datastore.Key) (int64, error)

    // CountTxn counts entities within a transaction.
    CountTxn(ctx context.Context, txn Transaction, ancestor *datastore.Key) (int64, error)

    // CountForQuery returns the count of entities matching the query.
    CountForQuery(ctx context.Context, query *datastore.Query) (int64, error)

    // CountForQueryTxn counts query results within a transaction.
    CountForQueryTxn(ctx context.Context, txn Transaction, query *datastore.Query) (int64, error)
}
```

---

#### Aggregator[E any]

```go
type Aggregator[E any] interface {
    // Sum calculates the sum of a numeric field.
    Sum(ctx context.Context, ancestor *datastore.Key, field string) (float64, error)

    // SumTxn calculates sum within a transaction.
    SumTxn(ctx context.Context, txn Transaction, ancestor *datastore.Key, field string) (float64, error)

    // Avg calculates the average of a numeric field.
    Avg(ctx context.Context, ancestor *datastore.Key, field string) (float64, error)

    // AvgTxn calculates average within a transaction.
    AvgTxn(ctx context.Context, txn Transaction, ancestor *datastore.Key, field string) (float64, error)

    // Aggregate calculates multiple sums and averages in a single query.
    Aggregate(ctx context.Context, ancestor *datastore.Key, sumFields, avgFields []string) (*query.AggregationResult, error)

    // AggregateTxn calculates aggregations within a transaction.
    AggregateTxn(ctx context.Context, txn Transaction, ancestor *datastore.Key, sumFields, avgFields []string) (*query.AggregationResult, error)
}
```

---

### Errors

Re-exported sentinel errors from the query package:

```go
var (
    ErrNilClient         = query.ErrNilClient
    ErrNilKey            = query.ErrNilKey
    ErrNilEntity         = query.ErrNilEntity
    ErrNilTransaction    = query.ErrNilTransaction
    ErrNilQuery          = query.ErrNilQuery
    ErrLengthMismatch    = query.ErrLengthMismatch
    ErrInvalidEntityType = query.ErrInvalidEntityType
)
```

---

## Query Package

The `query` package provides low-level datastore operations with input validation.

Import: `github.com/huysamen/dskit/query`

### Interfaces

```go
type Client interface {
    Client() *datastore.Client
}

type Transaction interface {
    Txn() *datastore.Transaction
}
```

---

### Query Operations

#### Query

```go
func Query[E any](ctx context.Context, client Client, q *datastore.Query) ([]*E, *datastore.Cursor, error)
```

Executes a query and returns all matching entities with a cursor for pagination.

**Type Parameters:**
- `E` - Entity type

**Parameters:**
- `ctx` - Context
- `client` - Client interface
- `q` - Datastore query

**Returns:**
- `[]*E` - Matching entities
- `*datastore.Cursor` - Cursor for next page (nil if no more results)
- `error` - Error if query fails

---

#### QueryTxn

```go
func QueryTxn[E any](ctx context.Context, txn Transaction, client Client, q *datastore.Query) ([]*E, *datastore.Cursor, error)
```

Executes a query within a transaction.

---

#### QueryOne

```go
func QueryOne[E any](ctx context.Context, client Client, q *datastore.Query) (*E, error)
```

Executes a query and returns the first matching entity.

**Returns:**
- `*E` - First matching entity (nil if none found)
- `error` - Error if query fails

---

#### QueryOneTxn

```go
func QueryOneTxn[E any](ctx context.Context, txn Transaction, client Client, q *datastore.Query) (*E, error)
```

Executes a single-result query within a transaction.

---

#### QueryKeys

```go
func QueryKeys(ctx context.Context, client Client, q *datastore.Query) ([]*datastore.Key, *datastore.Cursor, error)
```

Executes a keys-only query.

---

#### QueryKeysTxn

```go
func QueryKeysTxn(ctx context.Context, txn Transaction, client Client, q *datastore.Query) ([]*datastore.Key, *datastore.Cursor, error)
```

Executes a keys-only query within a transaction.

---

#### QueryOneKey

```go
func QueryOneKey(ctx context.Context, client Client, q *datastore.Query) (*datastore.Key, error)
```

Returns the first key matching the query.

---

#### QueryOneKeyTxn

```go
func QueryOneKeyTxn(ctx context.Context, txn Transaction, client Client, q *datastore.Query) (*datastore.Key, error)
```

Returns the first matching key within a transaction.

---

### Read Operations

#### Read

```go
func Read[E any](ctx context.Context, client Client, key *datastore.Key, entity *E) error
```

Reads a single entity by key into the provided entity pointer.

**Parameters:**
- `ctx` - Context
- `client` - Client interface
- `key` - Entity key
- `entity` - Pointer to entity to populate

**Returns:**
- `error` - Error if read fails

---

#### ReadTxn

```go
func ReadTxn[E any](txn Transaction, key *datastore.Key, entity *E) error
```

Reads a single entity within a transaction.

---

#### ReadMulti

```go
func ReadMulti[E any](ctx context.Context, client Client, keys []*datastore.Key, entities []*E) error
```

Reads multiple entities by keys.

**Parameters:**
- `keys` - Slice of keys to read
- `entities` - Slice of entity pointers to populate (must match keys length)

---

#### ReadMultiTxn

```go
func ReadMultiTxn[E any](txn Transaction, keys []*datastore.Key, entities []*E) error
```

Reads multiple entities within a transaction.

---

### Upsert Operations

#### Upsert

```go
func Upsert[E any](ctx context.Context, client Client, key *datastore.Key, entity *E) (*datastore.Key, error)
```

Creates or updates a single entity.

**Returns:**
- `*datastore.Key` - Complete key (with assigned ID if incomplete)
- `error` - Error if upsert fails

---

#### UpsertTxn

```go
func UpsertTxn[E any](txn Transaction, key *datastore.Key, entity *E) (*datastore.PendingKey, error)
```

Creates or updates within a transaction.

**Returns:**
- `*datastore.PendingKey` - Pending key (resolved on commit)

---

#### UpsertMulti

```go
func UpsertMulti[E any](ctx context.Context, client Client, keys []*datastore.Key, entities []*E) ([]*datastore.Key, error)
```

Creates or updates multiple entities.

---

#### UpsertMultiTxn

```go
func UpsertMultiTxn[E any](txn Transaction, keys []*datastore.Key, entities []*E) ([]*datastore.PendingKey, error)
```

Creates or updates multiple entities within a transaction.

---

### Delete Operations

#### Delete

```go
func Delete(ctx context.Context, client Client, key *datastore.Key) error
```

Deletes a single entity by key.

---

#### DeleteTxn

```go
func DeleteTxn(txn Transaction, key *datastore.Key) error
```

Deletes within a transaction.

---

#### DeleteMulti

```go
func DeleteMulti(ctx context.Context, client Client, keys []*datastore.Key) error
```

Deletes multiple entities by keys.

---

#### DeleteMultiTxn

```go
func DeleteMultiTxn(txn Transaction, keys []*datastore.Key) error
```

Deletes multiple entities within a transaction.

---

### Projection Operations

#### Project

```go
func Project[E any](ctx context.Context, client Client, q *datastore.Query, fields ...string) ([]*E, *datastore.Cursor, error)
```

Executes a projection query returning only specified fields.

**Parameters:**
- `q` - Base query
- `fields` - Field names to project

**Returns:**
- `[]*E` - Entities with only projected fields populated

---

#### ProjectTxn

```go
func ProjectTxn[E any](ctx context.Context, txn Transaction, client Client, q *datastore.Query, fields ...string) ([]*E, *datastore.Cursor, error)
```

Executes a projection query within a transaction.

---

#### ProjectOne

```go
func ProjectOne[E any](ctx context.Context, client Client, q *datastore.Query, fields ...string) (*E, error)
```

Returns the first projected result.

---

#### ProjectOneTxn

```go
func ProjectOneTxn[E any](ctx context.Context, txn Transaction, client Client, q *datastore.Query, fields ...string) (*E, error)
```

Returns the first projected result within a transaction.

---

### Existence Operations

#### Exists

```go
func Exists(ctx context.Context, client Client, key *datastore.Key) (bool, error)
```

Checks if an entity exists by key.

---

#### ExistsTxn

```go
func ExistsTxn(ctx context.Context, txn Transaction, key *datastore.Key) (bool, error)
```

Checks existence within a transaction.

---

#### ExistsForQuery

```go
func ExistsForQuery(ctx context.Context, client Client, q *datastore.Query) (bool, error)
```

Checks if any entity matches the query.

---

#### ExistsForQueryTxn

```go
func ExistsForQueryTxn(ctx context.Context, txn Transaction, client Client, q *datastore.Query) (bool, error)
```

Checks query existence within a transaction.

---

### Count Operations

#### CountForQuery

```go
func CountForQuery(ctx context.Context, client Client, q *datastore.Query) (int64, error)
```

Returns the count of entities matching the query using aggregation.

---

#### CountForQueryTxn

```go
func CountForQueryTxn(ctx context.Context, txn Transaction, client Client, q *datastore.Query) (int64, error)
```

Counts query results within a transaction.

---

### Aggregation Operations

#### AggregationResult

```go
type AggregationResult struct {
    Count int64              // Total count (only populated by WithCount variants)
    Sums  map[string]float64 // Sum results keyed by field name
    Avgs  map[string]float64 // Average results keyed by field name
}
```

---

#### Aggregate

```go
func Aggregate(ctx context.Context, client Client, q *datastore.Query, sumFields, avgFields []string) (*AggregationResult, error)
```

Calculates sum and average aggregations.

**Parameters:**
- `q` - Base query defining the entities to aggregate
- `sumFields` - Field names to sum
- `avgFields` - Field names to average

**Returns:**
- `*AggregationResult` - Aggregation results (Count will be 0)

---

#### AggregateTxn

```go
func AggregateTxn(ctx context.Context, txn Transaction, client Client, q *datastore.Query, sumFields, avgFields []string) (*AggregationResult, error)
```

Calculates aggregations within a transaction.

---

#### AggregateWithCount

```go
func AggregateWithCount(ctx context.Context, client Client, q *datastore.Query, sumFields, avgFields []string) (*AggregationResult, error)
```

Calculates aggregations including total count.

---

#### AggregateWithCountTxn

```go
func AggregateWithCountTxn(ctx context.Context, txn Transaction, client Client, q *datastore.Query, sumFields, avgFields []string) (*AggregationResult, error)
```

Calculates aggregations with count within a transaction.

---

### Sum Operations

#### SumForField

```go
func SumForField(ctx context.Context, client Client, q *datastore.Query, field string) (float64, error)
```

Calculates the sum of a single field.

---

#### SumForFieldTxn

```go
func SumForFieldTxn(ctx context.Context, txn Transaction, client Client, q *datastore.Query, field string) (float64, error)
```

Calculates sum within a transaction.

---

#### SumForFields

```go
func SumForFields(ctx context.Context, client Client, q *datastore.Query, fields ...string) (map[string]float64, error)
```

Calculates sums for multiple fields.

**Returns:**
- `map[string]float64` - Sums keyed by field name

---

#### SumForFieldsTxn

```go
func SumForFieldsTxn(ctx context.Context, txn Transaction, client Client, q *datastore.Query, fields ...string) (map[string]float64, error)
```

Calculates multiple sums within a transaction.

---

### Average Operations

#### AverageForField

```go
func AverageForField(ctx context.Context, client Client, q *datastore.Query, field string) (float64, error)
```

Calculates the average of a single field.

---

#### AverageForFieldTxn

```go
func AverageForFieldTxn(ctx context.Context, txn Transaction, client Client, q *datastore.Query, field string) (float64, error)
```

Calculates average within a transaction.

---

#### AverageForFields

```go
func AverageForFields(ctx context.Context, client Client, q *datastore.Query, fields ...string) (map[string]float64, error)
```

Calculates averages for multiple fields.

---

#### AverageForFieldsTxn

```go
func AverageForFieldsTxn(ctx context.Context, txn Transaction, client Client, q *datastore.Query, fields ...string) (map[string]float64, error)
```

Calculates multiple averages within a transaction.

---

### Query Package Errors

```go
var (
    // Client errors
    ErrNilClient          = errors.New("dskit: nil client")
    ErrNilDatastoreClient = errors.New("dskit: nil datastore client")

    // Key errors
    ErrNilKey  = errors.New("dskit: nil key")
    ErrNilKeys = errors.New("dskit: nil keys in slice")

    // Entity errors
    ErrNilEntity        = errors.New("dskit: nil entity")
    ErrNilEntityPointer = errors.New("dskit: nil entity pointer")
    ErrNilEntities      = errors.New("dskit: nil entities in slice")
    ErrInvalidEntityType = errors.New("dskit: entity must be a pointer to a struct")

    // Transaction errors
    ErrNilTransaction          = errors.New("dskit: nil transaction")
    ErrNilDatastoreTransaction = errors.New("dskit: nil datastore transaction")

    // Query errors
    ErrNilQuery = errors.New("dskit: nil query")

    // Field errors
    ErrNilFields  = errors.New("dskit: nil fields")
    ErrEmptyField = errors.New("dskit: empty field name")
    ErrNoFields   = errors.New("dskit: at least one field required")

    // Validation errors
    ErrLengthMismatch = errors.New("dskit: keys and entities length mismatch")

    // Aggregation errors
    ErrAggregationKeyNotFound = errors.New("dskit: aggregation key not found")
    ErrAggregationValueType   = errors.New("dskit: unexpected aggregation value type")
    ErrNilAggregationValue    = errors.New("dskit: nil aggregation value")
)
```

---

## Mock Package

Import: `github.com/huysamen/dskit/mock`

### MockClient

```go
type MockClient struct {
    // contains filtered or unexported fields
}

func NewMockClient(ctrl *gomock.Controller) *MockClient
```

### MockTransaction

```go
type MockTransaction struct {
    // contains filtered or unexported fields
}

func NewMockTransaction(ctrl *gomock.Controller) *MockTransaction
```

### MockRepo

```go
type MockRepo[E any] struct {
    // contains filtered or unexported fields
}

func NewMockRepo[E any](ctrl *gomock.Controller) *MockRepo[E]
```

---

## See Also

- [README.md](../README.md) - Getting started and usage examples
- [Google Cloud Datastore Documentation](https://cloud.google.com/datastore/docs)
- [Go Datastore Package](https://pkg.go.dev/cloud.google.com/go/datastore)
