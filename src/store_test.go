package mongodb

import (
	"context"
	"os"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/reasonr-lang/reasonr-engine/port"
	"github.com/reasonr-lang/reasonr-engine/port/porttest"
	"github.com/reasonr-lang/reasonr-engine/port/registry"
)

// TestRegistration: the store from engine.yaml (stores: {main: {type:
// mongodb, …}}) — the address in uri or in an environment variable, the
// database by default reasonr, unknown keys refused — pings its primary.
func TestRegistration(t *testing.T) {
	uri := os.Getenv("REASONR_TEST_MONGODB")
	f := registry.Registered().Stores["mongodb"]
	if f == nil {
		t.Fatal("the store is not registered")
	}
	open := func(yaml string) (any, error) {
		n, err := port.ParseNode([]byte(yaml))
		if err != nil {
			t.Fatal(err)
		}
		return f(n, registry.Deps{})
	}
	for yaml, want := range map[string]string{
		"{type: mongodb}": "set uri or uri_env",
		"{type: mongodb, uri_env: REASONR_TEST_NO_SUCH_URI}": "is empty",
		"{type: mongodb, uri: x, colour: red}":               "colour",
	} {
		if _, err := open(yaml); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", yaml, err, want)
		}
	}
	if uri == "" {
		t.Skip("REASONR_TEST_MONGODB is not set")
	}
	t.Setenv("REASONR_TEST_MONGODB_URI", uri)
	v, err := open("{type: mongodb, uri_env: REASONR_TEST_MONGODB_URI, database: t_registration}")
	if err != nil {
		t.Fatal(err)
	}
	s := v.(*Store)
	defer s.Close()
	if err := s.Ping(context.Background()); err != nil {
		t.Fatalf("ping: %v", err)
	}
	if s.Database().Name() != "t_registration" {
		t.Errorf("the database %q", s.Database().Name())
	}
}

// TestReviveAndDropTenant: dead timers come back to work, a tenant's or
// every tenant's; dropping a tenant deletes its documents in the model's
// and the engine's collections, not the outbox's nor another tenant's.
func TestReviveAndDropTenant(t *testing.T) {
	s := laid(t)
	ctx := context.Background()
	timers := s.db.Collection("rt_timers")
	for _, d := range []bson.D{
		{{Key: "tenant", Value: string(porttest.T1)}, {Key: "dead", Value: "gone"}, {Key: "attempts", Value: 5}},
		{{Key: "tenant", Value: string(porttest.T2)}, {Key: "dead", Value: "gone"}},
		{{Key: "tenant", Value: string(porttest.T1)}, {Key: "dead", Value: nil}},
	} {
		if _, err := timers.InsertOne(ctx, d); err != nil {
			t.Fatal(err)
		}
	}
	if n, err := s.Revive(ctx, porttest.T1); err != nil || n != 1 {
		t.Fatalf("revive of a tenant: %d %v", n, err)
	}
	if n, err := s.Revive(ctx, ""); err != nil || n != 1 {
		t.Fatalf("revive of all: %d %v", n, err)
	}
	for _, c := range []string{"e_drop", "rt_outbox", "ev_events"} {
		for _, tenant := range []port.Tenant{porttest.T1, porttest.T2} {
			if _, err := s.db.Collection(c).InsertOne(ctx, bson.D{{Key: "tenant", Value: string(tenant)}}); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := s.DropTenant(ctx, porttest.T1); err != nil {
		t.Fatal(err)
	}
	count := func(c string, tenant port.Tenant) int64 {
		n, err := s.db.Collection(c).CountDocuments(ctx, bson.D{{Key: "tenant", Value: string(tenant)}})
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	if count("e_drop", porttest.T1) != 0 || count("ev_events", porttest.T1) != 0 || count("rt_timers", porttest.T1) != 0 {
		t.Error("the tenant's documents are left")
	}
	if count("e_drop", porttest.T2) != 1 || count("rt_outbox", porttest.T1) != 1 {
		t.Error("another tenant's documents or the outbox were dropped")
	}
}
