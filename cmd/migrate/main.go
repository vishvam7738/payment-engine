// Command migrate brings the database schema up to date.
package main

import (
	"context"
	"log"

	"github.com/vishvam7738/payment-engine/internal/db"
)

func main() {
	ctx := context.Background()
	pool, err := db.Connect(ctx, db.URL())
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	applied, err := db.Migrate(ctx, pool)
	if err != nil {
		log.Fatal(err)
	}
	if len(applied) == 0 {
		log.Println("database is already up to date")
	}
	for _, name := range applied {
		log.Println("applied", name)
	}
}
