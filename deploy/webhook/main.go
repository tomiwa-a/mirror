package main

import (
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"sync/atomic"
	"time"
)

type receiver struct {
	fail atomic.Bool
	slow atomic.Int64
}

func main() {
	r := &receiver{}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /hook", r.hook)
	mux.HandleFunc("POST /fail", r.setFail(true))
	mux.HandleFunc("POST /ok", r.setFail(false))
	mux.HandleFunc("POST /slow", r.setSlow)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	addr := os.Getenv("ADDR")
	if addr == "" {
		addr = ":8081"
	}

	log.Printf("webhook receiver listening on %s", addr)
	log.Fatal(http.ListenAndServe(addr, mux))
}

func (r *receiver) hook(w http.ResponseWriter, req *http.Request) {
	if delay := time.Duration(r.slow.Load()) * time.Millisecond; delay > 0 {
		time.Sleep(delay)
	}

	body, _ := io.ReadAll(io.LimitReader(req.Body, 1<<20))

	if r.fail.Load() {
		http.Error(w, "forced failure", http.StatusInternalServerError)
		return
	}

	log.Printf("event=%s type=%s bytes=%d",
		req.Header.Get("X-Mirror-Event-Id"),
		req.Header.Get("X-Mirror-Event-Type"),
		len(body))

	w.WriteHeader(http.StatusOK)
}

func (r *receiver) setFail(fail bool) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		r.fail.Store(fail)
		fmt.Fprintf(w, "fail=%t\n", fail)
	}
}

func (r *receiver) setSlow(w http.ResponseWriter, req *http.Request) {
	ms, _ := strconv.Atoi(req.URL.Query().Get("ms"))
	r.slow.Store(int64(ms))
	fmt.Fprintf(w, "slow=%dms\n", ms)
}
