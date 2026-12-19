package plan

import "fmt"

// ResolveName finds the output an ORDER BY name refers to, among outputs
// with the given names whose keys identify what each computes. A name is
// ambiguous only if outputs of that name compute different values. It
// returns -1 when no output has the name.
func ResolveName(name string, names, keys []string) (int, error) {
	found := -1
	for j, n := range names {
		switch {
		case n != name:
		case found < 0:
			found = j
		case keys[j] != keys[found]:
			return -1, fmt.Errorf("order by %q is ambiguous: more than one output column has that name", name)
		}
	}
	return found, nil
}

// ErrOrderByUnknown reports an ORDER BY name that is no output.
func ErrOrderByUnknown(name string) error {
	return fmt.Errorf("%w: order by %q is not a group column or aggregate", ErrUnknownColumn, name)
}

// OrderColumns returns the aggregate result position each order sorts by.
func (q *Query) OrderColumns() ([]int, error) {
	if q.OrderAt != nil {
		return q.OrderAt, nil
	}
	names := make([]string, 0, len(q.GroupBy)+len(q.Aggs))
	keys := make([]string, 0, cap(names))
	for _, g := range q.GroupBy {
		names = append(names, Name(g, q.Aggs))
		keys = append(keys, Key(g))
	}
	for _, a := range q.Aggs {
		names = append(names, a.Name())
		keys = append(keys, AggKey(a))
	}
	idx := make([]int, len(q.Order))
	for i, o := range q.Order {
		j, err := ResolveName(o.Column, names, keys)
		if err != nil {
			return nil, err
		}
		if j < 0 {
			return nil, ErrOrderByUnknown(o.Column)
		}
		idx[i] = j
	}
	return idx, nil
}
