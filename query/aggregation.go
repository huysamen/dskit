package query

import (
	"context"
	"fmt"

	"cloud.google.com/go/datastore"
)

// AggregationResult holds the results of an aggregation query.
type AggregationResult struct {
	Count int64
	Sums  map[string]float64
	Avgs  map[string]float64
}

// Aggregate performs sum and avg aggregations on the specified fields.
// Use this when you need multiple aggregations in a single query for efficiency.
func Aggregate(
	ctx context.Context,
	client Client,
	query *datastore.Query,
	sumFields, avgFields []string,
) (*AggregationResult, error) {
	return aggregate(ctx, client, nil, query, false, sumFields, avgFields)
}

// AggregateTxn performs sum and avg aggregations within a transaction.
func AggregateTxn(
	ctx context.Context,
	txn Transaction,
	client Client,
	query *datastore.Query,
	sumFields, avgFields []string,
) (*AggregationResult, error) {
	return aggregate(ctx, client, txn, query, false, sumFields, avgFields)
}

// AggregateWithCount performs count, sum, and avg aggregations on the specified fields.
func AggregateWithCount(
	ctx context.Context,
	client Client,
	query *datastore.Query,
	sumFields, avgFields []string,
) (*AggregationResult, error) {
	return aggregate(ctx, client, nil, query, true, sumFields, avgFields)
}

// AggregateWithCountTxn performs count, sum, and avg aggregations within a transaction.
func AggregateWithCountTxn(
	ctx context.Context,
	txn Transaction,
	client Client,
	query *datastore.Query,
	sumFields, avgFields []string,
) (*AggregationResult, error) {
	return aggregate(ctx, client, txn, query, true, sumFields, avgFields)
}

func aggregate(
	ctx context.Context,
	client Client,
	txn Transaction,
	query *datastore.Query,
	includeCount bool,
	sumFields, avgFields []string,
) (*AggregationResult, error) {
	if err := requiresClient(client); err != nil {
		return nil, err
	}

	if err := requiresQuery(query); err != nil {
		return nil, err
	}

	if !includeCount {
		if err := requiresOneField(sumFields, avgFields); err != nil {
			return nil, err
		}
	}

	if txn != nil {
		query = query.Transaction(txn.Txn())
	}

	aq := query.NewAggregationQuery()

	if includeCount {
		aq = aq.WithCount("count")
	}

	for _, s := range sumFields {
		aq = aq.WithSum(s, s)
	}

	for _, a := range avgFields {
		aq = aq.WithAvg(a, a)
	}

	r, err := client.Client().RunAggregationQuery(ctx, aq)
	if err != nil {
		return nil, err
	}

	result := &AggregationResult{
		Sums: make(map[string]float64),
		Avgs: make(map[string]float64),
	}

	if includeCount {
		cv, err := extractAggregationValue(r, "count")
		if err != nil {
			return nil, err
		}

		result.Count, err = integerValue(cv)
		if err != nil {
			return nil, err
		}
	}

	for _, s := range sumFields {
		v, err := extractAggregationValue(r, s)
		if err != nil {
			return nil, fmt.Errorf("sum field %q: %w", s, err)
		}

		value, err := numericValue(v)
		if err != nil {
			return nil, fmt.Errorf("sum field %q: %w", s, err)
		}

		result.Sums[s] = value
	}

	for _, a := range avgFields {
		v, err := extractAggregationValue(r, a)
		if err != nil {
			return nil, fmt.Errorf("avg field %q: %w", a, err)
		}

		value, err := numericValue(v)
		if err != nil {
			return nil, fmt.Errorf("avg field %q: %w", a, err)
		}

		result.Avgs[a] = value
	}

	return result, nil
}

// Deprecated: Use Aggregate instead.
func QueryAggregations(
	ctx context.Context,
	client Client,
	query *datastore.Query,
	sumFields, avgFields []string,
) (map[string]float64, map[string]float64, error) {
	result, err := Aggregate(ctx, client, query, sumFields, avgFields)
	if err != nil {
		return nil, nil, err
	}
	return result.Sums, result.Avgs, nil
}

// Deprecated: Use AggregateTxn instead.
func QueryAggregationsTxn(
	ctx context.Context,
	txn Transaction,
	client Client,
	query *datastore.Query,
	sumFields, avgFields []string,
) (map[string]float64, map[string]float64, error) {
	result, err := AggregateTxn(ctx, txn, client, query, sumFields, avgFields)
	if err != nil {
		return nil, nil, err
	}
	return result.Sums, result.Avgs, nil
}

// Deprecated: Use AggregateWithCount instead.
func QueryAggregationsWithCount(
	ctx context.Context,
	client Client,
	query *datastore.Query,
	sumFields, avgFields []string,
) (int64, map[string]float64, map[string]float64, error) {
	result, err := AggregateWithCount(ctx, client, query, sumFields, avgFields)
	if err != nil {
		return 0, nil, nil, err
	}
	return result.Count, result.Sums, result.Avgs, nil
}

// Deprecated: Use AggregateWithCountTxn instead.
func QueryAggregationsWithCountTxn(
	ctx context.Context,
	txn Transaction,
	client Client,
	query *datastore.Query,
	sumFields, avgFields []string,
) (int64, map[string]float64, map[string]float64, error) {
	result, err := AggregateWithCountTxn(ctx, txn, client, query, sumFields, avgFields)
	if err != nil {
		return 0, nil, nil, err
	}
	return result.Count, result.Sums, result.Avgs, nil
}
