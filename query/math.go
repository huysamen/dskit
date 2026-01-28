package query

import (
	"fmt"

	"cloud.google.com/go/datastore/apiv1/datastorepb"
)

func numericValue(v *datastorepb.Value) (float64, error) {
	if v == nil {
		return 0, ErrNilAggregationValue
	}

	switch value := v.GetValueType().(type) {
	case *datastorepb.Value_IntegerValue:
		return float64(value.IntegerValue), nil
	case *datastorepb.Value_DoubleValue:
		return value.DoubleValue, nil
	default:
		return 0, fmt.Errorf("%w: got %T", ErrAggregationValueType, value)
	}
}

func integerValue(v *datastorepb.Value) (int64, error) {
	if v == nil {
		return 0, ErrNilAggregationValue
	}

	switch value := v.GetValueType().(type) {
	case *datastorepb.Value_IntegerValue:
		return value.IntegerValue, nil
	default:
		return 0, fmt.Errorf("%w: got %T", ErrAggregationValueType, value)
	}
}

func extractAggregationValue(result map[string]any, key string) (*datastorepb.Value, error) {
	val, ok := result[key]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrAggregationKeyNotFound, key)
	}

	v, ok := val.(*datastorepb.Value)
	if !ok {
		return nil, fmt.Errorf("%w: key %q has type %T", ErrAggregationValueType, key, val)
	}

	return v, nil
}
