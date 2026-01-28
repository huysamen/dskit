package dskit

import (
	"context"
	"errors"

	"cloud.google.com/go/datastore"
	q "github.com/huysamen/dskit/query"
)

// Reader provides read operations for entities.
type Reader[E any] interface {
	Read(ctx context.Context, key *datastore.Key) (*E, error)
	ReadTxn(txn q.Transaction, key *datastore.Key) (*E, error)
	ReadMulti(ctx context.Context, keys []*datastore.Key) ([]*E, error)
	ReadMultiTxn(txn q.Transaction, keys []*datastore.Key) ([]*E, error)
}

// Writer provides write operations for entities.
type Writer[E any] interface {
	Upsert(ctx context.Context, key *datastore.Key, entity *E) (*datastore.Key, error)
	UpsertTxn(txn q.Transaction, key *datastore.Key, entity *E) (*datastore.PendingKey, error)
	UpsertMulti(ctx context.Context, keys []*datastore.Key, entities []*E) ([]*datastore.Key, error)
	UpsertMultiTxn(txn q.Transaction, keys []*datastore.Key, entities []*E) ([]*datastore.PendingKey, error)
	Delete(ctx context.Context, key *datastore.Key) error
	DeleteTxn(txn q.Transaction, key *datastore.Key) error
	DeleteMulti(ctx context.Context, keys []*datastore.Key) error
	DeleteMultiTxn(txn q.Transaction, keys []*datastore.Key) error
}

// Lister provides list and query operations for entities.
type Lister[E any] interface {
	List(ctx context.Context, ancestor *datastore.Key, limit int, cursor string) ([]*E, *datastore.Cursor, error)
	ListTxn(ctx context.Context, txn q.Transaction, ancestor *datastore.Key, limit int, cursor string) ([]*E, *datastore.Cursor, error)
	ListPage(ctx context.Context, ancestor *datastore.Key, limit int, offset int) ([]*E, *datastore.Cursor, error)
	ListPageTxn(ctx context.Context, txn q.Transaction, ancestor *datastore.Key, limit int, offset int) ([]*E, *datastore.Cursor, error)
	ListKeys(ctx context.Context, ancestor *datastore.Key, limit int, cursor string) ([]*datastore.Key, *datastore.Cursor, error)
	ListKeysTxn(ctx context.Context, txn q.Transaction, ancestor *datastore.Key, limit int, cursor string) ([]*datastore.Key, *datastore.Cursor, error)
	ListAll(ctx context.Context, ancestor *datastore.Key) ([]*E, error)
	ListAllTxn(ctx context.Context, txn q.Transaction, ancestor *datastore.Key) ([]*E, error)
	ListAllKeys(ctx context.Context, ancestor *datastore.Key) ([]*datastore.Key, error)
	ListAllKeysTxn(ctx context.Context, txn q.Transaction, ancestor *datastore.Key) ([]*datastore.Key, error)
}

// Projector provides projection query operations.
// Projection queries return entities with only the specified fields populated; other fields will be zero values.
type Projector[E any] interface {
	ListProjection(ctx context.Context, ancestor *datastore.Key, limit int, cursor string, fields ...string) ([]*E, *datastore.Cursor, error)
	ListProjectionTxn(ctx context.Context, txn q.Transaction, ancestor *datastore.Key, limit int, cursor string, fields ...string) ([]*E, *datastore.Cursor, error)
	ListPageProjection(ctx context.Context, ancestor *datastore.Key, limit int, offset int, fields ...string) ([]*E, *datastore.Cursor, error)
	ListPageProjectionTxn(ctx context.Context, txn q.Transaction, ancestor *datastore.Key, limit int, offset int, fields ...string) ([]*E, *datastore.Cursor, error)
	ListAllProjection(ctx context.Context, ancestor *datastore.Key, fields ...string) ([]*E, error)
	ListAllProjectionTxn(ctx context.Context, txn q.Transaction, ancestor *datastore.Key, fields ...string) ([]*E, error)
}

// Checker provides existence and count operations.
type Checker[E any] interface {
	Exists(ctx context.Context, key *datastore.Key) (bool, error)
	ExistsTxn(ctx context.Context, txn q.Transaction, key *datastore.Key) (bool, error)
	ExistsForQuery(ctx context.Context, query *datastore.Query) (bool, error)
	ExistsForQueryTxn(ctx context.Context, txn q.Transaction, query *datastore.Query) (bool, error)
	Count(ctx context.Context, ancestor *datastore.Key) (int64, error)
	CountTxn(ctx context.Context, txn q.Transaction, ancestor *datastore.Key) (int64, error)
	CountForQuery(ctx context.Context, query *datastore.Query) (int64, error)
	CountForQueryTxn(ctx context.Context, txn q.Transaction, query *datastore.Query) (int64, error)
}

// Aggregator provides aggregation operations (sum, avg).
type Aggregator[E any] interface {
	Sum(ctx context.Context, ancestor *datastore.Key, field string) (float64, error)
	SumTxn(ctx context.Context, txn q.Transaction, ancestor *datastore.Key, field string) (float64, error)
	Avg(ctx context.Context, ancestor *datastore.Key, field string) (float64, error)
	AvgTxn(ctx context.Context, txn q.Transaction, ancestor *datastore.Key, field string) (float64, error)
	Aggregate(ctx context.Context, ancestor *datastore.Key, sumFields, avgFields []string) (*q.AggregationResult, error)
	AggregateTxn(ctx context.Context, txn q.Transaction, ancestor *datastore.Key, sumFields, avgFields []string) (*q.AggregationResult, error)
}

// KeyBuilder provides convenience methods for creating datastore keys.
// All methods use the repo's entity kind automatically.
type KeyBuilder interface {
	// NewKey creates a key with a string name.
	NewKey(name string) *datastore.Key
	// NewKeyWithAncestor creates a key with a string name and ancestor.
	NewKeyWithAncestor(name string, ancestor *datastore.Key) *datastore.Key
	// NewIDKey creates a key with an integer ID.
	NewIDKey(id int64) *datastore.Key
	// NewIDKeyWithAncestor creates a key with an integer ID and ancestor.
	NewIDKeyWithAncestor(id int64, ancestor *datastore.Key) *datastore.Key
	// IncompleteKey creates an incomplete key (ID will be auto-assigned on insert).
	IncompleteKey() *datastore.Key
	// IncompleteKeyWithAncestor creates an incomplete key with an ancestor.
	IncompleteKeyWithAncestor(ancestor *datastore.Key) *datastore.Key
}

// Repo provides full CRUD operations for entities, composing Reader, Writer, Lister, Projector, Checker, Aggregator, and KeyBuilder.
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

type CRUD[E any] = Repo[E]

type repo[E any] struct {
	client Client
	kind   string
}

func NewCRUDRepo[E any](client Client, kind string) Repo[E] {
	return &repo[E]{
		client: client,
		kind:   kind,
	}
}

func (r *repo[E]) Client() Client {
	return r.client
}

func (r *repo[E]) NewKey(name string) *datastore.Key {
	return datastore.NameKey(r.kind, name, nil)
}

func (r *repo[E]) NewKeyWithAncestor(name string, ancestor *datastore.Key) *datastore.Key {
	return datastore.NameKey(r.kind, name, ancestor)
}

func (r *repo[E]) NewIDKey(id int64) *datastore.Key {
	return datastore.IDKey(r.kind, id, nil)
}

func (r *repo[E]) NewIDKeyWithAncestor(id int64, ancestor *datastore.Key) *datastore.Key {
	return datastore.IDKey(r.kind, id, ancestor)
}

func (r *repo[E]) IncompleteKey() *datastore.Key {
	return datastore.IncompleteKey(r.kind, nil)
}

func (r *repo[E]) IncompleteKeyWithAncestor(ancestor *datastore.Key) *datastore.Key {
	return datastore.IncompleteKey(r.kind, ancestor)
}

func (r *repo[E]) newQuery(ancestor *datastore.Key, limit, offset int) *datastore.Query {
	query := datastore.NewQuery(r.kind)

	if ancestor != nil {
		query = query.Ancestor(ancestor)
	}

	if limit > 0 {
		query = query.Limit(limit)
	}

	if offset > 0 {
		query = query.Offset(offset)
	}

	return query
}

func (r *repo[E]) newQueryWithCursor(ancestor *datastore.Key, limit int, cursor string) (*datastore.Query, error) {
	query := r.newQuery(ancestor, limit, 0)

	if cursor != "" {
		c, err := datastore.DecodeCursor(cursor)
		if err != nil {
			return nil, err
		}

		query = query.Start(c)
	}

	return query, nil
}

func (r *repo[E]) Upsert(ctx context.Context, key *datastore.Key, entity *E) (*datastore.Key, error) {
	return q.Upsert(ctx, r.client, key, entity)
}

func (r *repo[E]) UpsertTxn(txn q.Transaction, key *datastore.Key, entity *E) (*datastore.PendingKey, error) {
	return q.UpsertTxn(txn, key, entity)
}

func (r *repo[E]) UpsertMulti(ctx context.Context, keys []*datastore.Key, entities []*E) ([]*datastore.Key, error) {
	return q.UpsertMulti(ctx, r.client, keys, entities)
}

func (r *repo[E]) UpsertMultiTxn(txn q.Transaction, keys []*datastore.Key, entities []*E) ([]*datastore.PendingKey, error) {
	return q.UpsertMultiTxn(txn, keys, entities)
}

func (r *repo[E]) Read(ctx context.Context, key *datastore.Key) (*E, error) {
	entity := new(E)

	err := q.Read(ctx, r.client, key, entity)
	if err != nil && errors.Is(err, datastore.ErrNoSuchEntity) {
		return nil, nil
	}

	return entity, err
}

func (r *repo[E]) ReadTxn(txn q.Transaction, key *datastore.Key) (*E, error) {
	entity := new(E)

	err := q.ReadTxn(txn, key, entity)
	if err != nil && errors.Is(err, datastore.ErrNoSuchEntity) {
		return nil, nil
	}

	return entity, err
}

func (r *repo[E]) ReadMulti(ctx context.Context, keys []*datastore.Key) ([]*E, error) {
	if len(keys) == 0 {
		return make([]*E, 0), nil
	}

	entities := make([]*E, len(keys))
	for i := range entities {
		entities[i] = new(E)
	}

	err := r.client.Client().GetMulti(ctx, keys, entities)
	if err == nil {
		return entities, nil
	}

	var me datastore.MultiError
	if !errors.As(err, &me) {
		return nil, err
	}

	for i, e := range me {
		if e == nil {
			continue
		}
		if errors.Is(e, datastore.ErrNoSuchEntity) {
			entities[i] = nil
		} else {
			return nil, err
		}
	}

	return entities, nil
}

func (r *repo[E]) ReadMultiTxn(txn q.Transaction, keys []*datastore.Key) ([]*E, error) {
	if len(keys) == 0 {
		return make([]*E, 0), nil
	}

	entities := make([]*E, len(keys))
	for i := range entities {
		entities[i] = new(E)
	}

	err := txn.Txn().GetMulti(keys, entities)
	if err == nil {
		return entities, nil
	}

	var me datastore.MultiError
	if !errors.As(err, &me) {
		return nil, err
	}

	for i, e := range me {
		if e == nil {
			continue
		}
		if errors.Is(e, datastore.ErrNoSuchEntity) {
			entities[i] = nil
		} else {
			return nil, err
		}
	}

	return entities, nil
}

func (r *repo[E]) List(ctx context.Context, ancestor *datastore.Key, limit int, cursor string) ([]*E, *datastore.Cursor, error) {
	query, err := r.newQueryWithCursor(ancestor, limit, cursor)
	if err != nil {
		return nil, nil, err
	}

	return q.Query[E](ctx, r.client, query)
}

func (r *repo[E]) ListTxn(ctx context.Context, txn q.Transaction, ancestor *datastore.Key, limit int, cursor string) ([]*E, *datastore.Cursor, error) {
	query, err := r.newQueryWithCursor(ancestor, limit, cursor)
	if err != nil {
		return nil, nil, err
	}

	return q.QueryTxn[E](ctx, txn, r.client, query)
}

func (r *repo[E]) ListPage(ctx context.Context, ancestor *datastore.Key, limit int, offset int) ([]*E, *datastore.Cursor, error) {
	query := r.newQuery(ancestor, limit, offset)
	return q.Query[E](ctx, r.client, query)
}

func (r *repo[E]) ListPageTxn(ctx context.Context, txn q.Transaction, ancestor *datastore.Key, limit int, offset int) ([]*E, *datastore.Cursor, error) {
	query := r.newQuery(ancestor, limit, offset)
	return q.QueryTxn[E](ctx, txn, r.client, query)
}

func (r *repo[E]) ListKeys(ctx context.Context, ancestor *datastore.Key, limit int, cursor string) ([]*datastore.Key, *datastore.Cursor, error) {
	query, err := r.newQueryWithCursor(ancestor, limit, cursor)
	if err != nil {
		return nil, nil, err
	}

	return q.QueryKeys(ctx, r.client, query)
}

func (r *repo[E]) ListKeysTxn(ctx context.Context, txn q.Transaction, ancestor *datastore.Key, limit int, cursor string) ([]*datastore.Key, *datastore.Cursor, error) {
	query, err := r.newQueryWithCursor(ancestor, limit, cursor)
	if err != nil {
		return nil, nil, err
	}

	return q.QueryKeysTxn(ctx, txn, r.client, query)
}

func (r *repo[E]) ListAll(ctx context.Context, ancestor *datastore.Key) ([]*E, error) {
	query := r.newQuery(ancestor, 0, 0)
	e, _, err := q.Query[E](ctx, r.client, query)
	return e, err
}

func (r *repo[E]) ListAllTxn(ctx context.Context, txn q.Transaction, ancestor *datastore.Key) ([]*E, error) {
	query := r.newQuery(ancestor, 0, 0)
	e, _, err := q.QueryTxn[E](ctx, txn, r.client, query)
	return e, err
}

func (r *repo[E]) ListAllKeys(ctx context.Context, ancestor *datastore.Key) ([]*datastore.Key, error) {
	query := r.newQuery(ancestor, 0, 0)
	keys, _, err := q.QueryKeys(ctx, r.client, query)
	return keys, err
}

func (r *repo[E]) ListAllKeysTxn(ctx context.Context, txn q.Transaction, ancestor *datastore.Key) ([]*datastore.Key, error) {
	query := r.newQuery(ancestor, 0, 0)
	keys, _, err := q.QueryKeysTxn(ctx, txn, r.client, query)
	return keys, err
}

func (r *repo[E]) ListProjection(ctx context.Context, ancestor *datastore.Key, limit int, cursor string, fields ...string) ([]*E, *datastore.Cursor, error) {
	query, err := r.newQueryWithCursor(ancestor, limit, cursor)
	if err != nil {
		return nil, nil, err
	}

	return q.Project[E](ctx, r.client, query, fields...)
}

func (r *repo[E]) ListProjectionTxn(ctx context.Context, txn q.Transaction, ancestor *datastore.Key, limit int, cursor string, fields ...string) ([]*E, *datastore.Cursor, error) {
	query, err := r.newQueryWithCursor(ancestor, limit, cursor)
	if err != nil {
		return nil, nil, err
	}

	return q.ProjectTxn[E](ctx, txn, r.client, query, fields...)
}

func (r *repo[E]) ListPageProjection(ctx context.Context, ancestor *datastore.Key, limit int, offset int, fields ...string) ([]*E, *datastore.Cursor, error) {
	query := r.newQuery(ancestor, limit, offset)
	return q.Project[E](ctx, r.client, query, fields...)
}

func (r *repo[E]) ListPageProjectionTxn(ctx context.Context, txn q.Transaction, ancestor *datastore.Key, limit int, offset int, fields ...string) ([]*E, *datastore.Cursor, error) {
	query := r.newQuery(ancestor, limit, offset)
	return q.ProjectTxn[E](ctx, txn, r.client, query, fields...)
}

func (r *repo[E]) ListAllProjection(ctx context.Context, ancestor *datastore.Key, fields ...string) ([]*E, error) {
	query := r.newQuery(ancestor, 0, 0)
	e, _, err := q.Project[E](ctx, r.client, query, fields...)
	return e, err
}

func (r *repo[E]) ListAllProjectionTxn(ctx context.Context, txn q.Transaction, ancestor *datastore.Key, fields ...string) ([]*E, error) {
	query := r.newQuery(ancestor, 0, 0)
	e, _, err := q.ProjectTxn[E](ctx, txn, r.client, query, fields...)
	return e, err
}

func (r *repo[E]) Delete(ctx context.Context, key *datastore.Key) error {
	return q.Delete(ctx, r.client, key)
}

func (r *repo[E]) DeleteTxn(txn q.Transaction, key *datastore.Key) error {
	return q.DeleteTxn(txn, key)
}

func (r *repo[E]) DeleteMulti(ctx context.Context, keys []*datastore.Key) error {
	return q.DeleteMulti(ctx, r.client, keys)
}

func (r *repo[E]) DeleteMultiTxn(txn q.Transaction, keys []*datastore.Key) error {
	return q.DeleteMultiTxn(txn, keys)
}

func (r *repo[E]) Exists(ctx context.Context, key *datastore.Key) (bool, error) {
	return q.Exists(ctx, r.client, key)
}

func (r *repo[E]) ExistsTxn(ctx context.Context, txn q.Transaction, key *datastore.Key) (bool, error) {
	return q.ExistsTxn(ctx, txn, key)
}

func (r *repo[E]) ExistsForQuery(ctx context.Context, query *datastore.Query) (bool, error) {
	return q.ExistsForQuery(ctx, r.client, query)
}

func (r *repo[E]) ExistsForQueryTxn(ctx context.Context, txn q.Transaction, query *datastore.Query) (bool, error) {
	return q.ExistsForQueryTxn(ctx, txn, r.client, query)
}

func (r *repo[E]) Count(ctx context.Context, ancestor *datastore.Key) (int64, error) {
	query := r.newQuery(ancestor, 0, 0)
	return q.CountForQuery(ctx, r.client, query)
}

func (r *repo[E]) CountTxn(ctx context.Context, txn q.Transaction, ancestor *datastore.Key) (int64, error) {
	query := r.newQuery(ancestor, 0, 0)
	return q.CountForQueryTxn(ctx, txn, r.client, query)
}

func (r *repo[E]) CountForQuery(ctx context.Context, query *datastore.Query) (int64, error) {
	return q.CountForQuery(ctx, r.client, query)
}

func (r *repo[E]) CountForQueryTxn(ctx context.Context, txn q.Transaction, query *datastore.Query) (int64, error) {
	return q.CountForQueryTxn(ctx, txn, r.client, query)
}

func (r *repo[E]) Sum(ctx context.Context, ancestor *datastore.Key, field string) (float64, error) {
	query := r.newQuery(ancestor, 0, 0)
	return q.SumForField(ctx, r.client, query, field)
}

func (r *repo[E]) SumTxn(ctx context.Context, txn q.Transaction, ancestor *datastore.Key, field string) (float64, error) {
	query := r.newQuery(ancestor, 0, 0)
	return q.SumForFieldTxn(ctx, txn, r.client, query, field)
}

func (r *repo[E]) Avg(ctx context.Context, ancestor *datastore.Key, field string) (float64, error) {
	query := r.newQuery(ancestor, 0, 0)
	return q.AverageForField(ctx, r.client, query, field)
}

func (r *repo[E]) AvgTxn(ctx context.Context, txn q.Transaction, ancestor *datastore.Key, field string) (float64, error) {
	query := r.newQuery(ancestor, 0, 0)
	return q.AverageForFieldTxn(ctx, txn, r.client, query, field)
}

func (r *repo[E]) Aggregate(ctx context.Context, ancestor *datastore.Key, sumFields, avgFields []string) (*q.AggregationResult, error) {
	query := r.newQuery(ancestor, 0, 0)
	return q.Aggregate(ctx, r.client, query, sumFields, avgFields)
}

func (r *repo[E]) AggregateTxn(ctx context.Context, txn q.Transaction, ancestor *datastore.Key, sumFields, avgFields []string) (*q.AggregationResult, error) {
	query := r.newQuery(ancestor, 0, 0)
	return q.AggregateTxn(ctx, txn, r.client, query, sumFields, avgFields)
}
