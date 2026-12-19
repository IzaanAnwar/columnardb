package schema

import "fmt"

// MaxColumns bounds the number of columns in a schema.
const MaxColumns = 4096

// ValidateSchema ensures schema meets all structural requirements.
// Returns error for any violation, nil for valid schemas.
func ValidateSchema(s *Schema) error {
	if s.Version <= 0 {
		return fmt.Errorf("schema version must be > 0")
	}

	if len(s.Columns) == 0 {
		return fmt.Errorf("schema must have at least one column")
	}
	if len(s.Columns) > MaxColumns {
		return fmt.Errorf("schema has %d columns, at most %d are allowed", len(s.Columns), MaxColumns)
	}

	seen := make(map[string]struct{})

	for _, col := range s.Columns {
		if col.Name == "" {
			return fmt.Errorf("column name cannot be empty")
		}
		if err := ValidateName(col.Name); err != nil {
			return err
		}

		if _, ok := seen[col.Name]; ok {
			return fmt.Errorf("duplicate column name: %s", col.Name)
		}
		seen[col.Name] = struct{}{}

		switch col.Type {
		case TypeInt64, TypeFloat64, TypeBool, TypeString, TypeTimestamp:
			// Valid type
		default:
			return fmt.Errorf("unsupported column type: %s", col.Type)
		}
	}

	sortSeen := make(map[string]struct{})
	for _, name := range s.SortBy {
		if _, ok := seen[name]; !ok {
			return fmt.Errorf("sort_by names unknown column %q", name)
		}
		if _, dup := sortSeen[name]; dup {
			return fmt.Errorf("sort_by names column %q twice", name)
		}
		sortSeen[name] = struct{}{}
	}

	return nil
}

// ValidateName checks that a column name is usable as an identifier:
// letters, digits and underscores, not starting with a digit, at most 128 bytes.
func ValidateName(name string) error {
	if name == "" {
		return fmt.Errorf("column name cannot be empty")
	}
	if len(name) > 128 {
		return fmt.Errorf("column name %q is longer than 128 bytes", name)
	}
	for i, r := range name {
		switch {
		case r == '_', r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z':
		case r >= '0' && r <= '9' && i > 0:
		default:
			return fmt.Errorf("column name %q: only letters, digits and _ are allowed, and it cannot start with a digit", name)
		}
	}
	return nil
}

// InitializeSchema sets derived runtime state for a validated schema.
// Must be called after ValidateSchema passes. Assumes schema is valid.
func InitializeSchema(s *Schema) {
	for i := range s.Columns {
		s.Columns[i].Index = i
	}
}
