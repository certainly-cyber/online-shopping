// SPDX-License-Identifier: Apache-2.0
package main

// ===== BEGIN M1 BENCHMARK =====

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	pb "github.com/GoogleCloudPlatform/microservices-demo/src/productcatalogservice/genproto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestCatalogMembershipAndRecovery(t *testing.T) {
	rows := []*pb.Product{{Id: "a"}, {Id: "b"}, {Id: "c"}}
	p, err := newCatalogPair("10.0.0.2", "9099", rows)
	if err != nil {
		t.Fatal(err)
	}
	two := []string{"10.0.0.2", "10.0.0.1"}
	if err = p.update(two, rows); err != nil {
		t.Fatal(err)
	}
	first := p.members.Load()
	if first.shard != 1 || first.local[0].Id != "c" || len(first.local) != 1 {
		t.Fatal("incorrect trailing half")
	}
	if p.update([]string{two[1], two[0]}, rows) != nil || p.members.Load() != first {
		t.Fatal("ordering changed membership")
	}
	for _, bad := range [][]string{nil, {"10.0.0.2"}, {"10.0.0.2", "10.0.0.2"}, {"10.0.0.3", "10.0.0.4"}, {"10.0.0.1", "10.0.0.2", "10.0.0.3"}} {
		if p.update(bad, rows) == nil || p.members.Load() != nil {
			t.Fatal("accepted invalid membership", bad)
		}
		svc := &productCatalog{pair: p}
		if _, err = svc.ListProducts(context.Background(), &pb.Empty{}); status.Code(err) != codes.Unavailable {
			t.Fatal(err)
		}
	}
	if err = p.update([]string{"10.0.0.3", "10.0.0.2"}, rows); err != nil {
		t.Fatal(err)
	}
	if v := p.members.Load(); v.shard != 0 || len(v.local) != 2 || v.expected != 1 {
		t.Fatal("incorrect recovered half")
	}
}

func TestCatalogOnlyRespondsToPeer(t *testing.T) {
	rows := []*pb.Product{{Id: "a"}, {Id: "b"}}
	p, err := newCatalogPair("10.0.0.1", "9099", rows)
	if err != nil {
		t.Fatal(err)
	}
	if err = p.update([]string{"10.0.0.2", "10.0.0.1"}, rows); err != nil {
		t.Fatal(err)
	}
	for origin, expected := range map[string]int{"10.0.0.1": 403, "10.0.0.2": 200, "10.0.0.3": 403} {
		req := httptest.NewRequest(http.MethodGet, "/shard", nil)
		req.RemoteAddr = origin + ":8090"
		w := httptest.NewRecorder()
		p.ServeHTTP(w, req)
		if w.Code != expected {
			t.Fatalf("%s: got %d", origin, w.Code)
		}
	}
	if p.inbound.Load() != 1 || p.outbound.Load() != 0 {
		t.Fatal("bad counters or recursive fetch")
	}
}

// ===== END M1 BENCHMARK =====
