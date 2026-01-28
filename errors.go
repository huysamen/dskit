package dskit

import q "github.com/huysamen/dskit/query"

// Re-exported sentinel errors from the query package.
// These can be checked using errors.Is().
var (
	// ErrNilClient is returned when a nil Client is provided.
	ErrNilClient = q.ErrNilClient

	// ErrNilKey is returned when a nil datastore.Key is provided.
	ErrNilKey = q.ErrNilKey

	// ErrNilEntity is returned when a nil entity is provided.
	ErrNilEntity = q.ErrNilEntity

	// ErrNilTransaction is returned when a nil Transaction is provided.
	ErrNilTransaction = q.ErrNilTransaction

	// ErrNilQuery is returned when a nil datastore.Query is provided.
	ErrNilQuery = q.ErrNilQuery

	// ErrLengthMismatch is returned when keys and entities slices have different lengths.
	ErrLengthMismatch = q.ErrLengthMismatch

	// ErrInvalidEntityType is returned when an entity is not a pointer to a struct.
	ErrInvalidEntityType = q.ErrInvalidEntityType
)
