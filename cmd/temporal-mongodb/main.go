package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/HenryGP/temporal-mongodb/mongodb"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	if len(os.Args) < 2 || os.Args[1] != "schema-init" {
		return errors.New("usage: temporal-mongodb schema-init -database DATABASE (set MONGODB_URI)")
	}
	flags := flag.NewFlagSet("schema-init", flag.ContinueOnError)
	database := flags.String("database", "", "MongoDB database name")
	if err := flags.Parse(os.Args[2:]); err != nil {
		return err
	}
	if *database == "" || flags.NArg() != 0 {
		return errors.New("schema-init requires -database and no positional arguments")
	}
	uri := os.Getenv("MONGODB_URI")
	if uri == "" {
		return errors.New("MONGODB_URI must be set")
	}
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		return errors.New("unable to initialize mongodb client; check MONGODB_URI")
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = client.Disconnect(ctx)
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := mongodb.InitializeSchema(ctx, client.Database(*database)); err != nil {
		return err
	}
	fmt.Println("MongoDB schema marker initialized (version 0)")
	return nil
}
