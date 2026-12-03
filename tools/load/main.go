// Command load measures latency through the public HTTP API of the demo wallet.
package main

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"sync"
	"time"
)

type sample struct {
	endpoint string
	elapsed  time.Duration
	err      error
}

func main() {
	base := flag.String("url", "http://127.0.0.1:8080", "public Gateway URL")
	a := flag.String("a", "11111111-1111-1111-1111-111111111111", "first test account")
	b := flag.String("b", "22222222-2222-2222-2222-222222222222", "second test account")
	requests := flag.Int("requests", 200, "number of HTTP requests")
	workers := flag.Int("concurrency", 4, "number of concurrent clients")
	mode := flag.String("mode", "read", "read or mixed (mixed also transfers one kopeck between the accounts)")
	timeout := flag.Duration("timeout", 3*time.Second, "HTTP request deadline")
	target := flag.Duration("target", 200*time.Millisecond, "response-time target")
	flag.Parse()
	if *a == "" || *b == "" || *a == *b || *requests < 1 || *workers < 1 || *target <= 0 || *timeout <= 0 || (*mode != "mixed" && *mode != "read") {
		flag.Usage()
		os.Exit(2)
	}
	host, err := url.Parse(*base)
	if err != nil || (host.Scheme != "http" && host.Scheme != "https") || host.Host == "" {
		fmt.Fprintln(os.Stderr, "expected an absolute HTTP(S) Gateway URL")
		os.Exit(2)
	}

	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConnsPerHost = *workers
	client := &http.Client{Timeout: *timeout, Transport: transport}
	defer transport.CloseIdleConnections()
	jobs := make(chan int)
	results := make(chan sample, *workers)
	var group sync.WaitGroup
	start := time.Now()
	for i := 0; i < min(*workers, *requests); i++ {
		group.Add(1)
		go func() {
			defer group.Done()
			for index := range jobs {
				results <- measure(client, strings.TrimRight(*base, "/"), *a, *b, *mode, index)
			}
		}()
	}
	go func() {
		for i := 0; i < *requests; i++ {
			jobs <- i
		}
		close(jobs)
		group.Wait()
		close(results)
	}()
	byEndpoint := make(map[string][]sample)
	for s := range results {
		byEndpoint[s.endpoint] = append(byEndpoint[s.endpoint], s)
	}
	window := time.Since(start)
	fmt.Printf("%d requests, %d clients, %.2f req/s over %v, target %v\n", *requests, *workers, float64(*requests)/window.Seconds(), window.Round(time.Millisecond), *target)
	failed := false
	for _, endpoint := range []string{"balance", "history", "transfer"} {
		rows := byEndpoint[endpoint]
		if len(rows) == 0 {
			continue
		}
		sort.Slice(rows, func(i, j int) bool { return rows[i].elapsed < rows[j].elapsed })
		ok, slow := 0, 0
		var firstError error
		for _, row := range rows {
			if row.err == nil {
				ok++
			} else if firstError == nil {
				firstError = row.err
			}
			if row.elapsed > *target {
				slow++
			}
		}
		percentile := func(p int) time.Duration { return rows[(len(rows)*p+99)/100-1].elapsed.Round(time.Microsecond) }
		fmt.Printf("%s: %d/%d successful (%.2f%%), p50=%v p95=%v p99=%v max=%v over_target=%d\n", endpoint, ok, len(rows), 100*float64(ok)/float64(len(rows)), percentile(50), percentile(95), percentile(99), percentile(100), slow)
		if firstError != nil {
			fmt.Fprintln(os.Stderr, endpoint, firstError)
		}
		failed = failed || firstError != nil || slow > 0
	}
	if failed {
		os.Exit(1)
	}
}

func measure(client *http.Client, base, a, b, mode string, index int) sample {
	from, to := a, b
	if (index/4)%2 == 1 {
		from, to = b, a
	}
	path := base + "/accounts/" + url.PathEscape(from) + "/"
	method, endpoint := http.MethodGet, "balance"
	var body []byte
	switch {
	case mode == "mixed" && index%4 == 3:
		method, endpoint, path = http.MethodPost, "transfer", path+"transfers"
		var id [16]byte
		rand.Read(id[:])
		id[6] = id[6]&0x0f | 0x40
		id[8] = id[8]&0x3f | 0x80
		key := fmt.Sprintf("%x-%x-%x-%x-%x", id[:4], id[4:6], id[6:8], id[8:10], id[10:])
		body, _ = json.Marshal(map[string]any{"recipientId": to, "transferId": key, "amount": map[string]string{"value": "0.01", "currencyCode": "RUB"}})
	case index%2 == 1:
		endpoint, path = "history", path+"operations?limit=10"
	default:
		path += "balance"
	}
	req, err := http.NewRequest(method, path, bytes.NewReader(body))
	if err != nil {
		return sample{endpoint: endpoint, err: err}
	}
	req.Header.Set("Content-Type", "application/json")
	start := time.Now()
	res, err := client.Do(req)
	if err == nil {
		defer res.Body.Close()
		var payload []byte
		payload, err = io.ReadAll(res.Body)
		if err == nil && (res.StatusCode != http.StatusOK || !json.Valid(payload)) {
			err = fmt.Errorf("HTTP %s: %.240s", res.Status, payload)
		}
	}
	return sample{endpoint: endpoint, elapsed: time.Since(start), err: err}
}
