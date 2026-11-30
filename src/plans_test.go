package postgres

import (
	"context"
	"strings"
	"testing"

	"github.com/tycheg/reasonr-engine/port"
	"github.com/tycheg/reasonr-engine/port/porttest"
)

// TestPlans: the plans of engine.yaml choose the access method of an
// index (compiler plan 0026); ensuring the schema again changes nothing,
// and a changed plan rebuilds the index.
func TestPlans(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t, false)
	def := func(name string) string {
		t.Helper()
		var d string
		if err := pool.QueryRow(ctx, "select indexdef from pg_indexes where schemaname = current_schema() and indexname like '%' || $1", name).Scan(&d); err != nil {
			t.Fatalf("index %s: %v", name, err)
		}
		return d
	}
	ensure := func(plans port.Plans) {
		t.Helper()
		s := New(pool, Options{Plans: plans})
		if err := s.EnsureSchema(ctx, porttest.Layout(), []port.Tenant{porttest.T1}, keep); err != nil {
			t.Fatal(err)
		}
	}
	plans := port.Plans{"Shop.Order.customer": {Using: "brin"}, "Shop.Totals.sum": {Using: "hash"}}
	ensure(plans)
	if d := def("customer"); !strings.Contains(d, "USING brin") {
		t.Errorf("customer: %s", d)
	}
	if d := def("sum"); !strings.Contains(d, "USING hash") {
		t.Errorf("sum: %s", d)
	}
	if d := def("code"); !strings.Contains(d, "USING btree") {
		t.Errorf("code: %s", d)
	}
	ensure(plans)
	ensure(nil)
	if d := def("customer"); !strings.Contains(d, "USING btree") || !strings.Contains(d, "id") {
		t.Errorf("customer back to the default: %s", d)
	}
	s := New(pool, Options{Plans: port.Plans{"Shop.Order.code": {Using: "hash"}}})
	if err := s.EnsureSchema(ctx, porttest.Layout(), []port.Tenant{porttest.T1}, keep); err == nil || !strings.Contains(err.Error(), "unique") {
		t.Errorf("a unique hash index: %v", err)
	}
}
