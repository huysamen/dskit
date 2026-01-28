package query

import (
	"fmt"

	"cloud.google.com/go/datastore/apiv1/datastorepb"
)

func numericValue(v *datastorepb.Value) (float64, error) {
	if v == nil {
		return 0, fmt.Errorf("aggregation value is nil")
	}

	switch value := v.GetValueType().(type) {
	case *datastorepb.Value_IntegerValue:
		return float64(value.IntegerValue), nil
	case *datastorepb.Value_DoubleValue:
		return value.DoubleValue, nil
	default:
		return 0, fmt.Errorf("unexpected value type %T for numeric aggregation", value)
	}
}

func integerValue(v *datastorepb.Value) (int64, error) {
	if v == nil {
		return 0, fmt.Errorf("aggregation value is nil")
	}

	switch value := v.GetValueType().(type) {
	case *datastorepb.Value_IntegerValue:
		return value.IntegerValue, nil
	default:
		return 0, fmt.Errorf("unexpected value type %T for integer aggregation", value)
	}
}

func extractAggregationValue(result map[string]any, key string) (*datastorepb.Value, error) {
	val, ok := result[key]
	if !ok {
		return nil, fmt.Errorf("aggregation result missing key %q", key)
	}

	v, ok := val.(*datastorepb.Value)
	if !ok {
		return nil, fmt.Errorf("aggregation result for %q has unexpected type %T", key, val)
	}

	return v, nil
}
