package main

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"sync/atomic"
	"time"
)

const replayWindow = 5 * time.Minute

type receiver struct {
	secret string
	fail   atomic.Bool
	slow   atomic.Int64
}

func main() {
	r := &receiver{secret: os.Getenv("HOOK_SECRET")}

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
	if err := r.verify(req, body); err != nil {
		log.Printf("rejected event=%s: %v", req.Header.Get("X-Mirror-Event-Id"), err)
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}

	log.Printf("verified event=%s type=%s body=%s",
		req.Header.Get("X-Mirror-Event-Id"), req.Header.Get("X-Mirror-Event-Type"), body)
	w.WriteHeader(http.StatusOK)
}

func (r *receiver) verify(req *http.Request, body []byte) error {
	if r.secret == "" {
		return nil
	}

	timestamp := req.Header.Get("X-Mirror-Timestamp")
	sent, err := strconv.ParseInt(timestamp, 10, 64)
	if err != nil {
		return fmt.Errorf("bad timestamp")
	}
	if age := time.Since(time.Unix(sent, 0)); age > replayWindow || age < -replayWindow {
		return fmt.Errorf("timestamp outside replay window")
	}

	mac := hmac.New(sha256.New, []byte(r.secret))
	mac.Write([]byte(timestamp + "."))
	mac.Write(body)
	want := "v1=" + hex.EncodeToString(mac.Sum(nil))
	if !hmac.Equal([]byte(want), []byte(req.Header.Get("X-Mirror-Signature"))) {
		return fmt.Errorf("bad signature")
	}
	return nil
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
