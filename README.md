# dskit

A type-safe abstraction layer over Google Cloud Datastore for Go, leveraging generics for strongly-typed CRUD operations, transaction support, query building, and aggregations.

[![Go Reference](https://pkg.go.dev/badge/github.com/huysamen/dskit.svg)](https://pkg.go.dev/github.com/huysamen/dskit)

## Features

- **Type-Safe Operations**: Go generics provide compile-time type checking for all CRUD operations
- **Transaction Support**: Full support for atomic multi-operation transactions with proper error aggregation
- **Query Building**: Cursor and offset-based pagination, projections, and aggregations
- **Composable Interfaces**: Use only the functionality you need through interface segregation
- **Schema Evolution**: Graceful handling of field mismatches for seamless schema changes
- **Testing Support**: Auto-generated mocks for all main interfaces

## Installation

```bash
go get github.com/huysamen/dskit
```

## Quick Start

```go
package main

import (
    "context"
    "log"

    "github.com/huysamen/dskit"
)

// Define your entity
type User struct {
    Name  string `datastore:"name"`
    Email string `datastore:"email"`
    Age   int    `datastore:"age"`
}

func main() {
    ctx := context.Background()

    // Create client (auto-detects GCP configuration)
    client, err := dskit.NewClient(ctx, "my-database")
    if err != nil {
        log.Fatal(err)
    }
    defer client.Client().Close()

    // Create a type-safe repository
    repo := dskit.NewCRUDRepo[User](client, "User")

    // Create a new user
    key := repo.NewKey("user-123")
    user := &User{Name: "Alice", Email: "alice@example.com", Age: 30}

    _, err = repo.Upsert(ctx, key, user)
    if err != nil {
        log.Fatal(err)
    }

    // Read the user back
    retrieved, err := repo.Read(ctx, key)
    if err != nil {
        log.Fatal(err)
    }
    log.Printf("Retrieved: %+v\n", retrieved)
}
```

## Architecture

### Core Interfaces

The library is built around three core interfaces:

```
┌─────────────────────────────────────────────────────────────┐
│                         Client                               │
│  - Wraps *datastore.Client                                  │
│  - Provides transaction factory                             │
└─────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────┐
│                      Transaction                             │
│  - Wraps *datastore.Transaction                             │
│  - Commit/Rollback with error aggregation                   │
└─────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────┐
│                        Repo[E]                               │
│  - Generic CRUD repository for entity type E                │
│  - Composes: Reader, Writer, Lister, Projector,            │
│              Checker, Aggregator, KeyBuilder                │
└─────────────────────────────────────────────────────────────┘
```

### Package Structure

```
dskit/
├── client.go          # Client interface and NewClient
├── transaction.go     # Transaction wrapper
├── repo.go            # Repo interface and implementation
├── errors.go          # Error re-exports
├── query/             # Low-level datastore operations
│   ├── query.go       # Query execution
│   ├── read.go        # Read operations
│   ├── upsert.go      # Upsert operations
│   ├── delete.go      # Delete operations
│   ├── project.go     # Projection queries
│   ├── exists.go      # Existence checks
│   ├── count.go       # Count aggregation
│   ├── aggregation.go # Sum/Average aggregations
│   ├── guard.go       # Input validation
│   └── errors.go      # Sentinel errors
└── mock/              # Generated mocks for testing
```

## Client Configuration

### Auto-Detection

`NewClient` automatically detects configuration from the environment:

```go
client, err := dskit.NewClient(ctx, "my-database")
```

Configuration sources (in order of precedence):

1. **Project ID**: `GCP_PROJECT_ID` environment variable, or GCP metadata service
2. **Credentials**: `GOOGLE_APPLICATION_CREDENTIALS` environment variable
3. **Emulator**: `DATASTORE_EMULATOR_HOST` for local development (falls back to `DATASTORE_PROJECT_ID`)

### Custom Options

Pass additional options to the underlying datastore client:

```go
client, err := dskit.NewClient(ctx, "my-database",
    option.WithEndpoint("custom-endpoint"),
    option.WithCredentialsFile("/path/to/credentials.json"),
)
```

### Local Development with Emulator

```bash
# Start the emulator
gcloud beta emulators datastore start

# Set environment variables
export DATASTORE_EMULATOR_HOST=localhost:8081
export DATASTORE_PROJECT_ID=my-project

# Your code will automatically connect to the emulator
```

## Repository Operations

### Creating a Repository

```go
// Create a repository for your entity type
repo := dskit.NewCRUDRepo[User](client, "User")

// CRUD is an alias for Repo
repo := dskit.NewCRUDRepo[User](client, "User") // type: dskit.CRUD[User]
```

### Key Building

```go
// Name-based key
key := repo.NewKey("user-123")

// Integer ID key
key := repo.NewIDKey(12345)

// Auto-generated ID (incomplete key)
key := repo.IncompleteKey()

// With ancestor
parentKey := repo.NewKey("org-456")
key := repo.NewKeyWithAncestor("user-123", parentKey)
key := repo.NewIDKeyWithAncestor(12345, parentKey)
key := repo.IncompleteKeyWithAncestor(parentKey)
```

### CRUD Operations

#### Create / Update (Upsert)

```go
// Single upsert
key, err := repo.Upsert(ctx, key, &user)

// Batch upsert
keys, err := repo.UpsertMulti(ctx, keys, users)
```

#### Read

```go
// Single read - returns (nil, nil) for non-existent entities
user, err := repo.Read(ctx, key)
if err != nil {
    return err
}
if user == nil {
    // Entity doesn't exist
}

// Batch read - nil entries for non-existent entities
users, err := repo.ReadMulti(ctx, keys)
```

#### Delete

```go
// Single delete
err := repo.Delete(ctx, key)

// Batch delete
err := repo.DeleteMulti(ctx, keys)
```

### Listing and Pagination

#### Cursor-Based Pagination

Efficient for large datasets with opaque cursors:

```go
// First page
users, cursor, err := repo.List(ctx, nil, 10, nil)

// Next page
users, cursor, err = repo.List(ctx, nil, 10, cursor)

// With ancestor filter
users, cursor, err := repo.List(ctx, ancestorKey, 10, nil)
```

#### Offset-Based Pagination

Simple but less efficient for large offsets:

```go
// Page 1 (items 0-9)
users, err := repo.ListPage(ctx, nil, 10, 0)

// Page 2 (items 10-19)
users, err := repo.ListPage(ctx, nil, 10, 10)
```

#### Fetch All

```go
// All entities
users, err := repo.ListAll(ctx, nil)

// All entities under ancestor
users, err := repo.ListAll(ctx, ancestorKey)

// Keys only
keys, err := repo.ListAllKeys(ctx, nil)
```

### Projections

Fetch only specific fields for efficiency:

```go
// Fetch only name and email fields
users, cursor, err := repo.ListProjection(ctx, nil, 10, nil, "name", "email")

// All projections
users, err := repo.ListAllProjection(ctx, nil, "name", "email")

// Offset-based projection
users, err := repo.ListPageProjection(ctx, nil, 10, 0, "name", "email")
```

### Existence Checks

```go
// Check by key
exists, err := repo.Exists(ctx, key)

// Check by query
query := datastore.NewQuery("User").FilterField("email", "=", "alice@example.com")
exists, err := repo.ExistsForQuery(ctx, query)
```

### Counting

```go
// Count all entities under ancestor
count, err := repo.Count(ctx, ancestorKey)

// Count with custom query
query := datastore.NewQuery("User").FilterField("age", ">=", 18)
count, err := repo.CountForQuery(ctx, query)
```

### Aggregations

```go
// Sum a single field
total, err := repo.Sum(ctx, nil, "age")

// Average a single field
avg, err := repo.Avg(ctx, nil, "age")

// Multiple aggregations at once
result, err := repo.Aggregate(ctx, nil,
    []string{"salary", "bonus"},  // sum fields
    []string{"age", "score"},     // average fields
)
// result.Sums["salary"], result.Sums["bonus"]
// result.Avgs["age"], result.Avgs["score"]
```

## Transactions

### Basic Transaction

```go
commit, err := client.RunInTransaction(ctx, func(txn dskit.Transaction) error {
    // Read
    user, err := repo.ReadTxn(txn, key)
    if err != nil {
        return err
    }

    // Modify
    user.Age++

    // Write (returns PendingKey, resolved on commit)
    _, err = repo.UpsertTxn(txn, key, user)
    return err
})
```

### Transaction with Multiple Operations

```go
commit, err := client.RunInTransaction(ctx, func(txn dskit.Transaction) error {
    // Read multiple entities
    users, err := repo.ReadMultiTxn(txn, keys)
    if err != nil {
        return err
    }

    // Batch update
    for _, user := range users {
        user.Status = "processed"
    }

    _, err = repo.UpsertMultiTxn(txn, keys, users)
    if err != nil {
        return err
    }

    // Delete some entities
    return repo.DeleteMultiTxn(txn, keysToDelete)
})
```

### Transaction Error Handling

When a transaction fails and rollback also fails, errors are aggregated:

```go
commit, err := client.RunInTransaction(ctx, func(txn dskit.Transaction) error {
    // ... operations
    return someError
})
if err != nil {
    // err may contain joined errors: original error + rollback error
    // Use errors.Is() or errors.As() to inspect
}
```

### All Operations Support Transactions

Every repository method has a transaction variant:

| Context-Based | Transaction-Based |
|---------------|-------------------|
| `Read()` | `ReadTxn()` |
| `ReadMulti()` | `ReadMultiTxn()` |
| `Upsert()` | `UpsertTxn()` |
| `UpsertMulti()` | `UpsertMultiTxn()` |
| `Delete()` | `DeleteTxn()` |
| `DeleteMulti()` | `DeleteMultiTxn()` |
| `List()` | `ListTxn()` |
| `ListPage()` | `ListPageTxn()` |
| `ListKeys()` | `ListKeysTxn()` |
| `ListAll()` | `ListAllTxn()` |
| `ListAllKeys()` | `ListAllKeysTxn()` |
| `ListProjection()` | `ListProjectionTxn()` |
| `ListPageProjection()` | `ListPageProjectionTxn()` |
| `ListAllProjection()` | `ListAllProjectionTxn()` |
| `Exists()` | `ExistsTxn()` |
| `ExistsForQuery()` | `ExistsForQueryTxn()` |
| `Count()` | `CountTxn()` |
| `CountForQuery()` | `CountForQueryTxn()` |
| `Sum()` | `SumTxn()` |
| `Avg()` | `AvgTxn()` |
| `Aggregate()` | `AggregateTxn()` |

## Error Handling

### Sentinel Errors

The library provides sentinel errors for common validation failures:

```go
import "github.com/huysamen/dskit"

// Available sentinel errors
dskit.ErrNilClient          // nil Client provided
dskit.ErrNilKey             // nil datastore.Key provided
dskit.ErrNilEntity          // nil entity provided
dskit.ErrNilTransaction     // nil Transaction provided
dskit.ErrNilQuery           // nil datastore.Query provided
dskit.ErrLengthMismatch     // keys and entities slices have different lengths
dskit.ErrInvalidEntityType  // entity is not a pointer to a struct
```

### Error Checking

```go
user, err := repo.Read(ctx, key)
if errors.Is(err, dskit.ErrNilKey) {
    // Handle nil key error
}
```

### Non-Existent Entity Handling

Unlike the raw datastore client, `Read()` returns `(nil, nil)` for non-existent entities:

```go
user, err := repo.Read(ctx, key)
if err != nil {
    return err // Actual error occurred
}
if user == nil {
    // Entity doesn't exist - not an error
    return ErrUserNotFound
}
// Use user...
```

For batch reads, non-existent entities are `nil` in the returned slice:

```go
users, err := repo.ReadMulti(ctx, keys)
if err != nil {
    return err
}
for i, user := range users {
    if user == nil {
        log.Printf("User at index %d doesn't exist", i)
        continue
    }
    // Process user...
}
```

## Composable Interfaces

The `Repo[E]` interface is composed of smaller, focused interfaces:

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
```

Use specific interfaces to limit dependencies:

```go
// Function that only needs read operations
func GetUser(reader dskit.Reader[User], key *datastore.Key) (*User, error) {
    return reader.Read(context.Background(), key)
}

// Function that only needs write operations
func SaveUser(writer dskit.Writer[User], key *datastore.Key, user *User) error {
    _, err := writer.Upsert(context.Background(), key, user)
    return err
}

// Function that only needs listing
func ListUsers(lister dskit.Lister[User]) ([]*User, error) {
    return lister.ListAll(context.Background(), nil)
}
```

### Interface Definitions

#### Reader[E]

```go
type Reader[E any] interface {
    Read(ctx context.Context, key *datastore.Key) (*E, error)
    ReadTxn(txn Transaction, key *datastore.Key) (*E, error)
    ReadMulti(ctx context.Context, keys []*datastore.Key) ([]*E, error)
    ReadMultiTxn(txn Transaction, keys []*datastore.Key) ([]*E, error)
}
```

#### Writer[E]

```go
type Writer[E any] interface {
    Upsert(ctx context.Context, key *datastore.Key, entity *E) (*datastore.Key, error)
    UpsertTxn(txn Transaction, key *datastore.Key, entity *E) (*datastore.PendingKey, error)
    UpsertMulti(ctx context.Context, keys []*datastore.Key, entities []*E) ([]*datastore.Key, error)
    UpsertMultiTxn(txn Transaction, keys []*datastore.Key, entities []*E) ([]*datastore.PendingKey, error)
    Delete(ctx context.Context, key *datastore.Key) error
    DeleteTxn(txn Transaction, key *datastore.Key) error
    DeleteMulti(ctx context.Context, keys []*datastore.Key) error
    DeleteMultiTxn(txn Transaction, keys []*datastore.Key) error
}
```

#### Lister[E]

```go
type Lister[E any] interface {
    List(ctx context.Context, ancestor *datastore.Key, limit int, cursor *datastore.Cursor) ([]*E, *datastore.Cursor, error)
    ListTxn(ctx context.Context, txn Transaction, ancestor *datastore.Key, limit int, cursor *datastore.Cursor) ([]*E, *datastore.Cursor, error)
    ListPage(ctx context.Context, ancestor *datastore.Key, limit, offset int) ([]*E, error)
    ListPageTxn(ctx context.Context, txn Transaction, ancestor *datastore.Key, limit, offset int) ([]*E, error)
    ListKeys(ctx context.Context, ancestor *datastore.Key, limit int, cursor *datastore.Cursor) ([]*datastore.Key, *datastore.Cursor, error)
    ListKeysTxn(ctx context.Context, txn Transaction, ancestor *datastore.Key, limit int, cursor *datastore.Cursor) ([]*datastore.Key, *datastore.Cursor, error)
    ListAll(ctx context.Context, ancestor *datastore.Key) ([]*E, error)
    ListAllTxn(ctx context.Context, txn Transaction, ancestor *datastore.Key) ([]*E, error)
    ListAllKeys(ctx context.Context, ancestor *datastore.Key) ([]*datastore.Key, error)
    ListAllKeysTxn(ctx context.Context, txn Transaction, ancestor *datastore.Key) ([]*datastore.Key, error)
}
```

#### Projector[E]

```go
type Projector[E any] interface {
    ListProjection(ctx context.Context, ancestor *datastore.Key, limit int, cursor *datastore.Cursor, fields ...string) ([]*E, *datastore.Cursor, error)
    ListProjectionTxn(ctx context.Context, txn Transaction, ancestor *datastore.Key, limit int, cursor *datastore.Cursor, fields ...string) ([]*E, *datastore.Cursor, error)
    ListPageProjection(ctx context.Context, ancestor *datastore.Key, limit, offset int, fields ...string) ([]*E, error)
    ListPageProjectionTxn(ctx context.Context, txn Transaction, ancestor *datastore.Key, limit, offset int, fields ...string) ([]*E, error)
    ListAllProjection(ctx context.Context, ancestor *datastore.Key, fields ...string) ([]*E, error)
    ListAllProjectionTxn(ctx context.Context, txn Transaction, ancestor *datastore.Key, fields ...string) ([]*E, error)
}
```

#### Checker[E]

```go
type Checker[E any] interface {
    Exists(ctx context.Context, key *datastore.Key) (bool, error)
    ExistsTxn(ctx context.Context, txn Transaction, key *datastore.Key) (bool, error)
    ExistsForQuery(ctx context.Context, query *datastore.Query) (bool, error)
    ExistsForQueryTxn(ctx context.Context, txn Transaction, query *datastore.Query) (bool, error)
    Count(ctx context.Context, ancestor *datastore.Key) (int64, error)
    CountTxn(ctx context.Context, txn Transaction, ancestor *datastore.Key) (int64, error)
    CountForQuery(ctx context.Context, query *datastore.Query) (int64, error)
    CountForQueryTxn(ctx context.Context, txn Transaction, query *datastore.Query) (int64, error)
}
```

#### Aggregator[E]

```go
type Aggregator[E any] interface {
    Sum(ctx context.Context, ancestor *datastore.Key, field string) (float64, error)
    SumTxn(ctx context.Context, txn Transaction, ancestor *datastore.Key, field string) (float64, error)
    Avg(ctx context.Context, ancestor *datastore.Key, field string) (float64, error)
    AvgTxn(ctx context.Context, txn Transaction, ancestor *datastore.Key, field string) (float64, error)
    Aggregate(ctx context.Context, ancestor *datastore.Key, sumFields, avgFields []string) (*query.AggregationResult, error)
    AggregateTxn(ctx context.Context, txn Transaction, ancestor *datastore.Key, sumFields, avgFields []string) (*query.AggregationResult, error)
}
```

#### KeyBuilder

```go
type KeyBuilder interface {
    NewKey(name string) *datastore.Key
    NewKeyWithAncestor(name string, ancestor *datastore.Key) *datastore.Key
    NewIDKey(id int64) *datastore.Key
    NewIDKeyWithAncestor(id int64, ancestor *datastore.Key) *datastore.Key
    IncompleteKey() *datastore.Key
    IncompleteKeyWithAncestor(ancestor *datastore.Key) *datastore.Key
}
```

## Testing with Mocks

The library provides auto-generated mocks using `go.uber.org/mock`:

```go
import (
    "testing"

    "github.com/huysamen/dskit/mock"
    "go.uber.org/mock/gomock"
)

func TestUserService(t *testing.T) {
    ctrl := gomock.NewController(t)
    defer ctrl.Finish()

    // Create mock repository
    mockRepo := mock.NewMockRepo[User](ctrl)

    // Set up expectations
    mockRepo.EXPECT().
        Read(gomock.Any(), gomock.Any()).
        Return(&User{Name: "Alice"}, nil)

    // Test your code
    service := NewUserService(mockRepo)
    user, err := service.GetUser("user-123")

    if err != nil {
        t.Fatalf("unexpected error: %v", err)
    }
    if user.Name != "Alice" {
        t.Errorf("expected Alice, got %s", user.Name)
    }
}
```

### Available Mocks

- `mock.MockClient` - Mocks the `Client` interface
- `mock.MockTransaction` - Mocks the `Transaction` interface
- `mock.MockRepo[E]` - Mocks the `Repo[E]` interface (generic)

### Generating Mocks

```bash
# Install mockgen
go install go.uber.org/mock/mockgen@latest

# Generate mocks (using task runner)
task mock

# Or manually
mockgen -destination mock/client.go -package mock github.com/huysamen/dskit Client
mockgen -destination mock/transaction.go -package mock github.com/huysamen/dskit Transaction
mockgen -destination mock/repo.go -package mock github.com/huysamen/dskit Repo
```

## Query Package

For advanced use cases, the `query` package provides low-level operations:

```go
import "github.com/huysamen/dskit/query"

// Direct query execution
q := datastore.NewQuery("User").FilterField("age", ">=", 18)
users, cursor, err := query.Query[User](ctx, client, q)

// Query for single result
user, err := query.QueryOne[User](ctx, client, q)

// Keys-only query
keys, cursor, err := query.QueryKeys(ctx, client, q)

// Projections
users, cursor, err := query.Project[User](ctx, client, q, "name", "email")

// Aggregations
result, err := query.Aggregate(ctx, client, q, []string{"salary"}, []string{"age"})
```

### Aggregation Result

```go
type AggregationResult struct {
    Count int64              // Total count (only with AggregateWithCount)
    Sums  map[string]float64 // Sum results by field name
    Avgs  map[string]float64 // Average results by field name
}
```

## Schema Evolution

The library gracefully handles schema changes by ignoring field mismatches during queries. This allows you to:

- Add new fields to entities without migrating existing data
- Remove fields from entities (old data with those fields will be ignored)
- Change field types (with caution - ensure compatibility)

```go
// Old entity version
type UserV1 struct {
    Name string `datastore:"name"`
}

// New entity version with additional field
type UserV2 struct {
    Name  string `datastore:"name"`
    Email string `datastore:"email"` // New field
}

// Reading old data with new struct works - Email will be zero value
repo := dskit.NewCRUDRepo[UserV2](client, "User")
user, _ := repo.Read(ctx, oldKey) // user.Email == ""
```

## Best Practices

### 1. Use Incomplete Keys for Auto-Generated IDs

```go
key := repo.IncompleteKey()
resultKey, err := repo.Upsert(ctx, key, &user)
// resultKey now contains the auto-generated ID
```

### 2. Prefer Cursor Pagination for Large Datasets

```go
// Cursor pagination is efficient regardless of position
var allUsers []*User
var cursor *datastore.Cursor

for {
    users, nextCursor, err := repo.List(ctx, nil, 100, cursor)
    if err != nil {
        return err
    }
    allUsers = append(allUsers, users...)

    if nextCursor == nil || len(users) < 100 {
        break
    }
    cursor = nextCursor
}
```

### 3. Use Projections for Partial Data

```go
// Only fetch needed fields for better performance
users, _, err := repo.ListProjection(ctx, nil, 100, nil, "name", "email")
```

### 4. Batch Operations for Efficiency

```go
// Batch operations are more efficient than individual calls
keys, err := repo.UpsertMulti(ctx, keys, users)
err := repo.DeleteMulti(ctx, keys)
```

### 5. Use Transactions for Atomic Operations

```go
// Ensure consistency with transactions
client.RunInTransaction(ctx, func(txn dskit.Transaction) error {
    // All operations here are atomic
    return nil
})
```

## License

See [LICENSE](LICENSE) file.
