package query

import (
	"fmt"
	"reflect"

	"cloud.google.com/go/datastore"
)

func requiresClient(client Client) error {
	if client == nil {
		return ErrNilClient
	}

	if client.Client() == nil {
		return ErrNilDatastoreClient
	}

	return nil
}

func requiresKey(key *datastore.Key) error {
	if key == nil {
		return ErrNilKey
	}

	return nil
}

func requiresKeys(keys []*datastore.Key) error {
	if keys == nil {
		return ErrNilKeys
	}

	for _, k := range keys {
		if err := requiresKey(k); err != nil {
			return err
		}
	}

	return nil
}

func requiresEntity(entity any) error {
	if entity == nil {
		return ErrNilEntity
	}

	v := reflect.ValueOf(entity)

	if v.Kind() != reflect.Pointer {
		return fmt.Errorf("%w: got %T", ErrInvalidEntityType, entity)
	}

	if v.IsNil() {
		return ErrNilEntityPointer
	}

	if v.Elem().Kind() != reflect.Struct {
		return fmt.Errorf("%w: got pointer to %s", ErrInvalidEntityType, v.Elem().Kind())
	}

	return nil
}

func requiresEntities[E any](entities []*E) error {
	if entities == nil {
		return ErrNilEntities
	}

	for _, e := range entities {
		if err := requiresEntity(e); err != nil {
			return err
		}
	}

	return nil
}

func requiresEqualLength[E any](keys []*datastore.Key, entities []*E) error {
	if len(keys) != len(entities) {
		return ErrLengthMismatch
	}

	return nil
}

func requiresTransaction(txn Transaction) error {
	if txn == nil {
		return ErrNilTransaction
	}

	if txn.Txn() == nil {
		return ErrNilDatastoreTransaction
	}

	return nil
}

func requiresQuery(query *datastore.Query) error {
	if query == nil {
		return ErrNilQuery
	}

	return nil
}

func requiresField(field string) error {
	if field == "" {
		return ErrEmptyField
	}

	return nil
}

func requiresFields(fields []string) error {
	if fields == nil {
		return ErrNilFields
	}

	for _, f := range fields {
		if err := requiresField(f); err != nil {
			return err
		}
	}

	return nil
}

func requiresOneField(fields ...[]string) error {
	if len(fields) == 0 {
		return ErrNoFields
	}

	found := false

	for _, fs := range fields {
		if len(fs) > 0 {
			found = true

			break
		}
	}

	if !found {
		return ErrNoFields
	}

	return nil
}
