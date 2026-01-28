package query

import "errors"

// Sentinel errors for validation failures.
// These can be checked using errors.Is().
var (
	// ErrNilClient is returned when a nil Client is provided.
	ErrNilClient = errors.New("client cannot be nil")

	// ErrNilDatastoreClient is returned when the underlying datastore client is nil.
	ErrNilDatastoreClient = errors.New("client datastore cannot be nil")

	// ErrNilKey is returned when a nil datastore.Key is provided.
	ErrNilKey = errors.New("key cannot be nil")

	// ErrNilKeys is returned when a nil keys slice is provided.
	ErrNilKeys = errors.New("keys cannot be nil")

	// ErrNilEntity is returned when a nil entity is provided.
	ErrNilEntity = errors.New("entity is nil")

	// ErrNilEntityPointer is returned when a nil entity pointer is provided.
	ErrNilEntityPointer = errors.New("entity pointer is nil")

	// ErrNilEntities is returned when a nil entities slice is provided.
	ErrNilEntities = errors.New("entities cannot be nil")

	// ErrNilTransaction is returned when a nil Transaction is provided.
	ErrNilTransaction = errors.New("transaction cannot be nil")

	// ErrNilDatastoreTransaction is returned when the underlying datastore transaction is nil.
	ErrNilDatastoreTransaction = errors.New("transaction datastore cannot be nil")

	// ErrNilQuery is returned when a nil datastore.Query is provided.
	ErrNilQuery = errors.New("query cannot be nil")

	// ErrNilFields is returned when a nil fields slice is provided.
	ErrNilFields = errors.New("fields cannot be nil")

	// ErrEmptyField is returned when an empty field name is provided.
	ErrEmptyField = errors.New("field cannot be empty")

	// ErrNoFields is returned when no fields are provided but at least one is required.
	ErrNoFields = errors.New("at least one field must be provided")

	// ErrLengthMismatch is returned when keys and entities slices have different lengths.
	ErrLengthMismatch = errors.New("keys and entities must have the same length")

	// ErrInvalidEntityType is returned when an entity is not a pointer to a struct.
	ErrInvalidEntityType = errors.New("entity must be a pointer to a struct")

	// ErrAggregationKeyNotFound is returned when an expected aggregation result key is missing.
	ErrAggregationKeyNotFound = errors.New("aggregation key not found")

	// ErrAggregationValueType is returned when an aggregation value has an unexpected type.
	ErrAggregationValueType = errors.New("unexpected aggregation value type")

	// ErrNilAggregationValue is returned when an aggregation value is nil.
	ErrNilAggregationValue = errors.New("aggregation value is nil")
)
