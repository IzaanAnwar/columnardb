// Package schema defines the data model and validation for columnar schemas.
//
// A schema defines:
//   - Column types and nullability
//   - Column ordering (columns can only be appended, never removed or reordered)
//   - An optional sort key: rows of each segment are sorted by it when the
//     segment is written, which makes per-block min/max statistics tight and
//     lets range filters on those columns skip most of the data.
//
// Schema validation ensures structural integrity before any data operations.
package schema

// ColumnType represents the supported data types for columns.
type ColumnType string

const (
	// TypeInt64 represents 64-bit signed integers.
	TypeInt64 ColumnType = "int64"
	// TypeFloat64 represents 64-bit floating point numbers (NaN is rejected).
	TypeFloat64 ColumnType = "float64"
	// TypeBool represents boolean values.
	TypeBool ColumnType = "bool"
	// TypeString represents UTF-8 strings.
	TypeString ColumnType = "string"
	// TypeTimestamp represents Unix epoch milliseconds (UTC).
	TypeTimestamp ColumnType = "timestamp"
)

// IsIntegral reports whether values of this type are stored as int64.
func (t ColumnType) IsIntegral() bool { return t == TypeInt64 || t == TypeTimestamp }

// Column defines a single field in the schema.
type Column struct {
	Name     string     `json:"name"`     // Column name (unique within schema)
	Type     ColumnType `json:"type"`     // Data type
	Nullable bool       `json:"nullable"` // Whether null values are allowed
	Index    int        `json:"-"`        // Runtime position index (set by InitializeSchema)
}

// Schema defines the structure of stored data.
type Schema struct {
	Version int      `json:"version"`           // Schema version, bumped on every change
	Columns []Column `json:"columns"`           // Ordered list of columns
	SortBy  []string `json:"sort_by,omitempty"` // Optional sort key, applied per segment
}

// Lookup returns the column with the given name.
func (s *Schema) Lookup(name string) (Column, bool) {
	for _, c := range s.Columns {
		if c.Name == name {
			return c, true
		}
	}
	return Column{}, false
}

// Clone returns a deep copy of the schema.
func (s *Schema) Clone() *Schema {
	c := &Schema{Version: s.Version}
	c.Columns = append([]Column(nil), s.Columns...)
	c.SortBy = append([]string(nil), s.SortBy...)
	return c
}
