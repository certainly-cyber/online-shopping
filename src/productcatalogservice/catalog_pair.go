// Copyright 2026 Online Boutique benchmark contributors
// SPDX-License-Identifier: Apache-2.0

package main

// ===== BEGIN M1 BENCHMARK =====

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	pb "github.com/GoogleCloudPlatform/microservices-demo/src/productcatalogservice/genproto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const peerTimeout = 1500 * time.Millisecond

// A pair always owns contiguous halves of the same immutable input file.
// An instance serves its half only. A peer request never calls another peer.
type catalogPair struct {
	self, port, version         string
	client                      *http.Client
	members                     atomic.Pointer[catalogView]
	outbound, inbound, failures atomic.Uint64
}
type catalogView struct {
	peer     string
	shard    int
	local    []*pb.Product
	expected int
	wire     []byte
}

func addressPair(self string, answers []string) (string, int, error) {
	unique := map[string]bool{}
	for _, a := range answers {
		if ip := net.ParseIP(a); ip != nil && ip.To4() != nil {
			unique[ip.To4().String()] = true
		}
	}
	if len(unique) != 2 || !unique[self] {
		return "", -1, errors.New("need two IPv4 addresses including this Pod")
	}
	var ips []string
	for ip := range unique {
		ips = append(ips, ip)
	}
	sort.Strings(ips)
	if ips[0] == self {
		return ips[1], 0, nil
	}
	return ips[0], 1, nil
}

func (p *catalogPair) update(ips []string, products []*pb.Product) error {
	peer, shard, err := addressPair(p.self, ips)
	if err != nil {
		p.members.Store(nil)
		return err
	}
	if v := p.members.Load(); v != nil && v.peer == peer {
		return nil
	}
	half := (len(products) + 1) / 2
	part := products[:half:half]
	if shard == 1 {
		part = products[half:]
	}
	wire, err := proto.Marshal(&pb.ListProductsResponse{Products: part})
	if err != nil {
		p.members.Store(nil)
		return err
	}
	p.members.Store(&catalogView{peer: peer, shard: shard, local: part, expected: len(products) - len(part), wire: wire})
	log.Infof("catalog membership self=%s peer=%s shard=%d local_products=%d", p.self, peer, shard, len(part))
	return nil
}

func newCatalogPair(self, port string, products []*pb.Product) (*catalogPair, error) {
	ip := net.ParseIP(self)
	if ip == nil || ip.To4() == nil || len(products) < 2 {
		return nil, errors.New("need POD_IP (IPv4) and at least two products")
	}
	data, err := proto.MarshalOptions{Deterministic: true}.Marshal(&pb.ListProductsResponse{Products: products})
	if err != nil {
		return nil, err
	}
	dialer := net.Dialer{LocalAddr: &net.TCPAddr{IP: ip}, Timeout: peerTimeout}
	tr := &http.Transport{DialContext: dialer.DialContext, MaxIdleConnsPerHost: 32, IdleConnTimeout: 30 * time.Second}
	return &catalogPair{self: self, port: port, version: fmt.Sprintf("%x", sha256.Sum256(data)),
		client: &http.Client{Transport: tr, Timeout: peerTimeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}

func startCatalogPair(products []*pb.Product) (*catalogPair, error) {
	switch os.Getenv("BOUTIQUE_SHARDS") {
	case "", "1":
		return nil, nil
	case "2":
	default:
		return nil, errors.New("BOUTIQUE_SHARDS must be 1 or 2")
	}
	if os.Getenv("ALLOYDB_CLUSTER_NAME") != "" {
		return nil, errors.New("the sharded experiment uses a static products.json")
	}
	port := os.Getenv("PEER_PORT")
	if port == "" {
		port = "9099"
	}
	p, err := newCatalogPair(os.Getenv("POD_IP"), port, products)
	if err != nil {
		return nil, err
	}
	fixed, svc := os.Getenv("PEER_IPS"), os.Getenv("PEER_SERVICE")
	if fixed != "" {
		if err := p.update(strings.Split(fixed, ","), products); err != nil {
			return nil, err
		}
	} else if svc == "" {
		return nil, errors.New("missing PEER_SERVICE")
	}
	ln, err := net.Listen("tcp4", net.JoinHostPort(p.self, p.port))
	if err != nil {
		return nil, err
	}
	srv := &http.Server{Handler: p, ReadHeaderTimeout: 2 * time.Second, WriteTimeout: 3 * time.Second, IdleTimeout: 30 * time.Second}
	go func() {
		if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()
	if fixed == "" {
		go func() {
			for {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				ips, err := net.DefaultResolver.LookupIP(ctx, "ip4", svc)
				cancel()
				var addrs []string
				if err == nil {
					for _, ip := range ips {
						addrs = append(addrs, ip.String())
					}
				}
				// Drop stale membership on lookup errors or a rollout with extra endpoints.
				_ = p.update(addrs, products)
				time.Sleep(2 * time.Second)
			}
		}()
	}
	return p, nil
}

func (p *catalogPair) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	v := p.members.Load()
	if r.Method != "GET" {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if r.URL.Path == "/stats" {
		peer, shard := "", -1
		if v != nil {
			peer, shard = v.peer, v.shard
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"service": "productcatalogservice", "self": p.self, "peer": peer, "shard": shard,
			"outbound": p.outbound.Load(), "inbound": p.inbound.Load(), "errors": p.failures.Load(), "ready": v != nil})
		return
	}
	if v == nil {
		http.Error(w, "waiting for two members", http.StatusServiceUnavailable)
		return
	}
	switch r.URL.Path {
	case "/readyz":
		// A separate nonrecursive check avoids counting health probes as business RPCs.
		if _, err := p.request(r.Context(), v, "/member"); err != nil {
			http.Error(w, "peer not ready", 503)
			return
		}
		w.WriteHeader(http.StatusOK)
	case "/shard", "/member":
		src, _, _ := net.SplitHostPort(r.RemoteAddr)
		if src != v.peer {
			http.Error(w, "unexpected source", http.StatusForbidden)
			return
		}
		w.Header().Set("X-Catalog-Version", p.version)
		w.Header().Set("X-Catalog-Shard", fmt.Sprint(v.shard))
		if r.URL.Path == "/member" {
			w.WriteHeader(http.StatusOK)
			return
		}
		p.inbound.Add(1)
		w.Header().Set("Content-Type", "application/x-protobuf")
		_, _ = w.Write(v.wire)
	default:
		http.NotFound(w, r)
	}
}

func (p *catalogPair) request(ctx context.Context, v *catalogView, path string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", "http://"+net.JoinHostPort(v.peer, p.port)+path, nil)
	if err != nil {
		return nil, err
	}
	resp, err := p.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.Header.Get("X-Catalog-Version") != p.version ||
		resp.Header.Get("X-Catalog-Shard") != fmt.Sprint(1-v.shard) || v != p.members.Load() {
		return nil, errors.New("unavailable peer, mismatched catalog or stale membership")
	}
	const maxSize = 4 << 20
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxSize+1))
	if len(b) > maxSize {
		return nil, errors.New("oversized catalog shard")
	}
	return b, err
}

func (p *catalogPair) fetch(ctx context.Context, v *catalogView) ([]*pb.Product, error) {
	n := p.outbound.Add(1)
	start := time.Now()
	b, err := p.request(ctx, v, "/shard")
	var reply pb.ListProductsResponse
	if err == nil {
		err = proto.Unmarshal(b, &reply)
	}
	if err != nil || len(reply.Products) != v.expected {
		p.failures.Add(1)
		return nil, status.Error(codes.Unavailable, "cannot retrieve the matching catalog shard")
	}
	if n == 1 || n%100 == 0 {
		log.Infof("catalog peer_read self=%s peer=%s products=%d elapsed_us=%d outbound=%d", p.self, v.peer, len(reply.Products), time.Since(start).Microseconds(), n)
	}
	return reply.Products, nil
}

// List and search need both halves. GetProduct can complete locally for owned keys.
func (p *productCatalog) productsFor(ctx context.Context, id string) ([]*pb.Product, error) {
	if p.pair == nil {
		return p.parseCatalog(), nil
	}
	v := p.pair.members.Load()
	if v == nil {
		p.pair.failures.Add(1)
		return nil, status.Error(codes.Unavailable, "catalog membership incomplete")
	}
	if id != "" {
		for _, x := range v.local {
			if x.Id == id {
				return v.local, nil
			}
		}
	}
	remote, err := p.pair.fetch(ctx, v)
	if err != nil {
		return nil, err
	}
	if id != "" {
		return remote, nil
	}
	if v.shard == 0 {
		return append(v.local, remote...), nil
	}
	return append(remote, v.local...), nil
}

// ===== END M1 BENCHMARK =====
