# Examples

This document provides practical examples for common use cases with dskit.

## Table of Contents

- [Basic Setup](#basic-setup)
- [Entity Design](#entity-design)
- [CRUD Operations](#crud-operations)
- [Queries and Filters](#queries-and-filters)
- [Pagination](#pagination)
- [Transactions](#transactions)
- [Aggregations](#aggregations)
- [Testing](#testing)
- [Error Handling Patterns](#error-handling-patterns)
- [Production Patterns](#production-patterns)

---

## Basic Setup

### Minimal Setup

```go
package main

import (
    "context"
    "log"

    "github.com/huysamen/dskit"
)

func main() {
    ctx := context.Background()

    // Create client - auto-detects configuration
    client, err := dskit.NewClient(ctx, "")  // Empty string = default database
    if err != nil {
        log.Fatal(err)
    }
    defer client.Client().Close()

    // Create repository
    repo := dskit.NewCRUDRepo[User](client, "User")

    // Use repository...
}
```

### With Custom Configuration

```go
import (
    "google.golang.org/api/option"
)

client, err := dskit.NewClient(ctx, "my-database",
    option.WithCredentialsFile("/path/to/service-account.json"),
)
```

### For Local Development (Emulator)

```bash
# Terminal 1: Start emulator
gcloud beta emulators datastore start --project=test-project

# Terminal 2: Set environment and run app
export DATASTORE_EMULATOR_HOST=localhost:8081
export DATASTORE_PROJECT_ID=test-project
go run main.go
```

---

## Entity Design

### Basic Entity

```go
type User struct {
    Name      string    `datastore:"name"`
    Email     string    `datastore:"email"`
    Age       int       `datastore:"age"`
    CreatedAt time.Time `datastore:"created_at"`
}
```

### Entity with Nested Structs

```go
type Address struct {
    Street  string `datastore:"street"`
    City    string `datastore:"city"`
    Country string `datastore:"country"`
}

type User struct {
    Name    string  `datastore:"name"`
    Address Address `datastore:"address"`  // Flattened into parent
}
```

### Entity with Slices

```go
type User struct {
    Name  string   `datastore:"name"`
    Tags  []string `datastore:"tags"`
    Roles []string `datastore:"roles"`
}
```

### Entity with Omit Options

```go
type User struct {
    Name     string `datastore:"name"`
    Password string `datastore:"-"`              // Never stored
    Age      int    `datastore:"age,omitempty"`  // Omit if zero
    Internal string `datastore:"internal,noindex"` // Not indexed
}
```

---

## CRUD Operations

### Create with Auto-Generated ID

```go
func CreateUser(repo dskit.Repo[User], user *User) (*datastore.Key, error) {
    ctx := context.Background()

    // Use incomplete key for auto-generated ID
    key := repo.IncompleteKey()
    return repo.Upsert(ctx, key, user)
}

// Usage
user := &User{Name: "Alice", Email: "alice@example.com"}
key, err := CreateUser(repo, user)
// key.ID contains the auto-generated integer ID
```

### Create with Named Key

```go
func CreateUserWithEmail(repo dskit.Repo[User], user *User) (*datastore.Key, error) {
    ctx := context.Background()

    // Use email as the key name (must be unique)
    key := repo.NewKey(user.Email)
    return repo.Upsert(ctx, key, user)
}
```

### Read with Not Found Handling

```go
func GetUser(repo dskit.Repo[User], keyName string) (*User, error) {
    ctx := context.Background()

    key := repo.NewKey(keyName)
    user, err := repo.Read(ctx, key)
    if err != nil {
        return nil, fmt.Errorf("read user: %w", err)
    }
    if user == nil {
        return nil, ErrUserNotFound  // Your custom error
    }
    return user, nil
}
```

### Update Existing Entity

```go
func UpdateUserEmail(repo dskit.Repo[User], keyName, newEmail string) error {
    ctx := context.Background()

    key := repo.NewKey(keyName)

    // Read current state
    user, err := repo.Read(ctx, key)
    if err != nil {
        return err
    }
    if user == nil {
        return ErrUserNotFound
    }

    // Update and save
    user.Email = newEmail
    _, err = repo.Upsert(ctx, key, user)
    return err
}
```

### Delete

```go
func DeleteUser(repo dskit.Repo[User], keyName string) error {
    ctx := context.Background()
    key := repo.NewKey(keyName)
    return repo.Delete(ctx, key)
}
```

### Batch Operations

```go
func CreateUsers(repo dskit.Repo[User], users []*User) ([]*datastore.Key, error) {
    ctx := context.Background()

    // Create incomplete keys for all users
    keys := make([]*datastore.Key, len(users))
    for i := range users {
        keys[i] = repo.IncompleteKey()
    }

    return repo.UpsertMulti(ctx, keys, users)
}

func GetUsers(repo dskit.Repo[User], keyNames []string) ([]*User, error) {
    ctx := context.Background()

    keys := make([]*datastore.Key, len(keyNames))
    for i, name := range keyNames {
        keys[i] = repo.NewKey(name)
    }

    users, err := repo.ReadMulti(ctx, keys)
    if err != nil {
        return nil, err
    }

    // Note: non-existent users will be nil in the slice
    return users, nil
}
```

---

## Queries and Filters

### Using Custom Queries

dskit repositories provide listing methods, but for complex queries you can use the query package directly:

```go
import "github.com/huysamen/dskit/query"

func FindActiveAdults(client dskit.Client) ([]*User, error) {
    ctx := context.Background()

    q := datastore.NewQuery("User").
        FilterField("age", ">=", 18).
        FilterField("status", "=", "active").
        Order("name")

    users, _, err := query.Query[User](ctx, client, q)
    return users, err
}
```

### Query with Pagination

```go
func SearchUsers(client dskit.Client, minAge int, limit int, cursor *datastore.Cursor) ([]*User, *datastore.Cursor, error) {
    ctx := context.Background()

    q := datastore.NewQuery("User").
        FilterField("age", ">=", minAge).
        Limit(limit)

    if cursor != nil {
        q = q.Start(*cursor)
    }

    return query.Query[User](ctx, client, q)
}
```

### Query for Single Result

```go
func FindUserByEmail(client dskit.Client, email string) (*User, error) {
    ctx := context.Background()

    q := datastore.NewQuery("User").
        FilterField("email", "=", email).
        Limit(1)

    return query.QueryOne[User](ctx, client, q)
}
```

### Keys-Only Query

```go
func GetUserKeysByStatus(client dskit.Client, status string) ([]*datastore.Key, error) {
    ctx := context.Background()

    q := datastore.NewQuery("User").
        FilterField("status", "=", status).
        KeysOnly()

    keys, _, err := query.QueryKeys(ctx, client, q)
    return keys, err
}
```

---

## Pagination

### Cursor-Based Pagination (Recommended)

```go
type UserPage struct {
    Users      []*User
    NextCursor string  // Encoded cursor for client
    HasMore    bool
}

func ListUsersPaginated(repo dskit.Repo[User], pageSize int, encodedCursor string) (*UserPage, error) {
    ctx := context.Background()

    // Decode cursor from client
    var cursor *datastore.Cursor
    if encodedCursor != "" {
        c, err := datastore.DecodeCursor(encodedCursor)
        if err != nil {
            return nil, fmt.Errorf("invalid cursor: %w", err)
        }
        cursor = &c
    }

    // Fetch page
    users, nextCursor, err := repo.List(ctx, nil, pageSize, cursor)
    if err != nil {
        return nil, err
    }

    // Build response
    page := &UserPage{
        Users:   users,
        HasMore: nextCursor != nil && len(users) == pageSize,
    }

    if nextCursor != nil {
        page.NextCursor = nextCursor.String()
    }

    return page, nil
}
```

### Offset-Based Pagination

```go
type UserPageOffset struct {
    Users    []*User
    Page     int
    PageSize int
    HasMore  bool
}

func ListUsersOffset(repo dskit.Repo[User], page, pageSize int) (*UserPageOffset, error) {
    ctx := context.Background()

    offset := page * pageSize

    // Fetch one extra to check if there are more
    users, err := repo.ListPage(ctx, nil, pageSize+1, offset)
    if err != nil {
        return nil, err
    }

    hasMore := len(users) > pageSize
    if hasMore {
        users = users[:pageSize]  // Remove the extra
    }

    return &UserPageOffset{
        Users:    users,
        Page:     page,
        PageSize: pageSize,
        HasMore:  hasMore,
    }, nil
}
```

### Iterating All Entities

```go
func ProcessAllUsers(repo dskit.Repo[User], process func(*User) error) error {
    ctx := context.Background()

    var cursor *datastore.Cursor
    batchSize := 100

    for {
        users, nextCursor, err := repo.List(ctx, nil, batchSize, cursor)
        if err != nil {
            return err
        }

        for _, user := range users {
            if err := process(user); err != nil {
                return err
            }
        }

        if nextCursor == nil || len(users) < batchSize {
            break
        }
        cursor = nextCursor
    }

    return nil
}
```

---

## Transactions

### Simple Transaction

```go
func TransferCredits(repo dskit.Repo[User], fromKey, toKey *datastore.Key, amount int) error {
    client := repo.Client()
    ctx := context.Background()

    _, err := client.RunInTransaction(ctx, func(txn dskit.Transaction) error {
        // Read both users
        fromUser, err := repo.ReadTxn(txn, fromKey)
        if err != nil {
            return err
        }
        if fromUser == nil {
            return errors.New("sender not found")
        }

        toUser, err := repo.ReadTxn(txn, toKey)
        if err != nil {
            return err
        }
        if toUser == nil {
            return errors.New("recipient not found")
        }

        // Check balance
        if fromUser.Credits < amount {
            return errors.New("insufficient credits")
        }

        // Transfer
        fromUser.Credits -= amount
        toUser.Credits += amount

        // Save both
        if _, err := repo.UpsertTxn(txn, fromKey, fromUser); err != nil {
            return err
        }
        if _, err := repo.UpsertTxn(txn, toKey, toUser); err != nil {
            return err
        }

        return nil
    })

    return err
}
```

### Transaction with Retry Logic

Datastore automatically retries transactions on contention. Configure retries:

```go
_, err := client.RunInTransaction(ctx, func(txn dskit.Transaction) error {
    // Transaction logic...
    return nil
}, datastore.MaxAttempts(5))
```

### Cross-Entity Transaction

```go
type Order struct {
    UserID    string  `datastore:"user_id"`
    ProductID string  `datastore:"product_id"`
    Quantity  int     `datastore:"quantity"`
    Total     float64 `datastore:"total"`
}

type Inventory struct {
    ProductID string `datastore:"product_id"`
    Stock     int    `datastore:"stock"`
}

func PlaceOrder(
    client dskit.Client,
    orderRepo dskit.Repo[Order],
    inventoryRepo dskit.Repo[Inventory],
    order *Order,
) (*datastore.Key, error) {
    ctx := context.Background()

    var orderKey *datastore.Key

    _, err := client.RunInTransaction(ctx, func(txn dskit.Transaction) error {
        // Check inventory
        invKey := inventoryRepo.NewKey(order.ProductID)
        inv, err := inventoryRepo.ReadTxn(txn, invKey)
        if err != nil {
            return err
        }
        if inv == nil || inv.Stock < order.Quantity {
            return errors.New("insufficient stock")
        }

        // Reduce inventory
        inv.Stock -= order.Quantity
        if _, err := inventoryRepo.UpsertTxn(txn, invKey, inv); err != nil {
            return err
        }

        // Create order
        pendingKey, err := orderRepo.UpsertTxn(txn, orderRepo.IncompleteKey(), order)
        if err != nil {
            return err
        }

        // We'll get the real key after commit
        // Store pending key reference for now
        _ = pendingKey

        return nil
    })

    return orderKey, err
}
```

---

## Aggregations

### Count Entities

```go
func CountActiveUsers(repo dskit.Repo[User]) (int64, error) {
    ctx := context.Background()

    q := datastore.NewQuery("User").FilterField("status", "=", "active")
    return repo.CountForQuery(ctx, q)
}
```

### Sum and Average

```go
func GetUserStatistics(repo dskit.Repo[User]) (*Statistics, error) {
    ctx := context.Background()

    // Calculate multiple aggregations at once
    result, err := repo.Aggregate(ctx, nil,
        []string{"total_purchases", "total_spent"},  // Sum fields
        []string{"age", "satisfaction_score"},        // Average fields
    )
    if err != nil {
        return nil, err
    }

    return &Statistics{
        TotalPurchases: result.Sums["total_purchases"],
        TotalSpent:     result.Sums["total_spent"],
        AverageAge:     result.Avgs["age"],
        AvgSatisfaction: result.Avgs["satisfaction_score"],
    }, nil
}
```

### Aggregation with Filter

```go
func GetPremiumUserStats(client dskit.Client) (*query.AggregationResult, error) {
    ctx := context.Background()

    q := datastore.NewQuery("User").
        FilterField("subscription", "=", "premium")

    return query.AggregateWithCount(ctx, client, q,
        []string{"lifetime_value"},  // sums
        []string{"tenure_months"},    // averages
    )
}
```

---

## Testing

### Unit Test with Mocks

```go
package service

import (
    "context"
    "testing"

    "github.com/huysamen/dskit"
    "github.com/huysamen/dskit/mock"
    "go.uber.org/mock/gomock"
    "cloud.google.com/go/datastore"
)

type UserService struct {
    repo dskit.Repo[User]
}

func (s *UserService) GetUser(id string) (*User, error) {
    ctx := context.Background()
    key := s.repo.NewKey(id)
    return s.repo.Read(ctx, key)
}

func TestGetUser_Success(t *testing.T) {
    ctrl := gomock.NewController(t)
    defer ctrl.Finish()

    mockRepo := mock.NewMockRepo[User](ctrl)

    expectedUser := &User{Name: "Alice", Email: "alice@example.com"}

    // Set up expectations
    mockRepo.EXPECT().
        NewKey("user-123").
        Return(datastore.NameKey("User", "user-123", nil))

    mockRepo.EXPECT().
        Read(gomock.Any(), gomock.Any()).
        Return(expectedUser, nil)

    // Test
    service := &UserService{repo: mockRepo}
    user, err := service.GetUser("user-123")

    if err != nil {
        t.Fatalf("unexpected error: %v", err)
    }
    if user.Name != "Alice" {
        t.Errorf("expected Alice, got %s", user.Name)
    }
}

func TestGetUser_NotFound(t *testing.T) {
    ctrl := gomock.NewController(t)
    defer ctrl.Finish()

    mockRepo := mock.NewMockRepo[User](ctrl)

    mockRepo.EXPECT().NewKey(gomock.Any()).Return(datastore.NameKey("User", "unknown", nil))
    mockRepo.EXPECT().Read(gomock.Any(), gomock.Any()).Return(nil, nil)  // Not found

    service := &UserService{repo: mockRepo}
    user, err := service.GetUser("unknown")

    if err != nil {
        t.Fatalf("unexpected error: %v", err)
    }
    if user != nil {
        t.Error("expected nil user for not found")
    }
}
```

### Integration Test with Emulator

```go
package integration

import (
    "context"
    "os"
    "testing"

    "github.com/huysamen/dskit"
)

func TestIntegration(t *testing.T) {
    // Skip if not running with emulator
    if os.Getenv("DATASTORE_EMULATOR_HOST") == "" {
        t.Skip("Skipping integration test: DATASTORE_EMULATOR_HOST not set")
    }

    ctx := context.Background()

    client, err := dskit.NewClient(ctx, "")
    if err != nil {
        t.Fatalf("create client: %v", err)
    }
    defer client.Client().Close()

    repo := dskit.NewCRUDRepo[User](client, "User")

    // Test create
    user := &User{Name: "Test User", Email: "test@example.com"}
    key, err := repo.Upsert(ctx, repo.IncompleteKey(), user)
    if err != nil {
        t.Fatalf("create user: %v", err)
    }

    // Test read
    retrieved, err := repo.Read(ctx, key)
    if err != nil {
        t.Fatalf("read user: %v", err)
    }
    if retrieved.Name != user.Name {
        t.Errorf("expected %s, got %s", user.Name, retrieved.Name)
    }

    // Cleanup
    _ = repo.Delete(ctx, key)
}
```

---

## Error Handling Patterns

### Handling Specific Errors

```go
import (
    "errors"
    "github.com/huysamen/dskit"
)

func SafeRead(repo dskit.Repo[User], key *datastore.Key) (*User, error) {
    ctx := context.Background()

    user, err := repo.Read(ctx, key)
    if errors.Is(err, dskit.ErrNilKey) {
        return nil, fmt.Errorf("invalid key provided")
    }
    if err != nil {
        return nil, fmt.Errorf("database error: %w", err)
    }
    if user == nil {
        return nil, ErrUserNotFound
    }
    return user, nil
}
```

### Transaction Error Handling

```go
func SafeTransaction(client dskit.Client) error {
    ctx := context.Background()

    _, err := client.RunInTransaction(ctx, func(txn dskit.Transaction) error {
        // Transaction logic...
        return nil
    })

    if err != nil {
        // err may contain multiple joined errors if rollback failed
        // Use errors.Is/As to check for specific errors
        if errors.Is(err, context.DeadlineExceeded) {
            return fmt.Errorf("transaction timed out: %w", err)
        }
        return fmt.Errorf("transaction failed: %w", err)
    }

    return nil
}
```

---

## Production Patterns

### Repository with Logging

```go
type LoggingUserRepo struct {
    dskit.Repo[User]
    logger *slog.Logger
}

func (r *LoggingUserRepo) Read(ctx context.Context, key *datastore.Key) (*User, error) {
    r.logger.Debug("reading user", "key", key.String())

    user, err := r.Repo.Read(ctx, key)
    if err != nil {
        r.logger.Error("read failed", "key", key.String(), "error", err)
        return nil, err
    }

    if user == nil {
        r.logger.Debug("user not found", "key", key.String())
    }

    return user, nil
}
```

### Repository Factory

```go
type Repositories struct {
    Users    dskit.Repo[User]
    Orders   dskit.Repo[Order]
    Products dskit.Repo[Product]
}

func NewRepositories(client dskit.Client) *Repositories {
    return &Repositories{
        Users:    dskit.NewCRUDRepo[User](client, "User"),
        Orders:   dskit.NewCRUDRepo[Order](client, "Order"),
        Products: dskit.NewCRUDRepo[Product](client, "Product"),
    }
}

// Usage
repos := NewRepositories(client)
user, _ := repos.Users.Read(ctx, userKey)
orders, _ := repos.Orders.ListAll(ctx, userKey)  // Orders under user
```

### Graceful Shutdown

```go
func main() {
    ctx, cancel := context.WithCancel(context.Background())
    defer cancel()

    client, err := dskit.NewClient(ctx, "")
    if err != nil {
        log.Fatal(err)
    }

    // Handle shutdown
    sigCh := make(chan os.Signal, 1)
    signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

    go func() {
        <-sigCh
        log.Println("Shutting down...")
        cancel()

        // Close client connection
        if err := client.Client().Close(); err != nil {
            log.Printf("Error closing client: %v", err)
        }
    }()

    // Run application...
}
```

---

## See Also

- [README.md](../README.md) - Getting started guide
- [API.md](API.md) - Complete API reference
