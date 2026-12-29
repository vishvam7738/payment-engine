// Package env reads settings from environment variables.
package env

import "os"

// Or returns the variable, or fallback if it is not set.
func Or(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}
