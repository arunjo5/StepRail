package main

import (
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"time"

	"execengine/internal/ledgercheck"
)

// This test-only proxy sits outside the worker and LedgerCore. It withholds
// a genuine 201 before a single response byte reaches the worker. The script
// observes the transaction ID, kills the worker and checks for a cached replay.
func gate(hold string) error {
	if hold != "post" && hold != "reverse" {
		return errors.New("gate requires -hold post or -hold reverse")
	}
	proxy := httputil.NewSingleHostReverseProxy(must(url.Parse(*base)))
	proxy.ModifyResponse = func(res *http.Response) error {
		op := "post"
		if strings.HasSuffix(res.Request.URL.Path, "/reverse") {
			op = "reverse"
		}
		if hold != op || res.StatusCode != http.StatusCreated {
			return nil
		}
		var tx struct{ ID, Status string }
		if json.NewDecoder(res.Body).Decode(&tx) != nil || !ledgercheck.ValidID(tx.ID) ||
			tx.Status != "committed" || res.Header.Get("Idempotent-Replayed") != "" {
			return errors.New("expected a fresh ledger commit")
		}
		log.Printf("holding %s %s", op, tx.ID)
		<-res.Request.Context().Done()
		return res.Request.Context().Err()
	}
	s := http.Server{Addr: ":8081", Handler: proxy, ReadHeaderTimeout: 5 * time.Second}
	return s.ListenAndServe()
}
