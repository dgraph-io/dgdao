package main

import (
	"context"
	"log"
	"time"

	"github.com/dgraph-io/dgdao/dgtest"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := dgtest.WaitReady(ctx); err != nil {
		log.Fatal(err)
	}
}
