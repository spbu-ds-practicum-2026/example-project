package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"strings"
	"sync/atomic"
	"time"
)

// DropResponseProxy is a client-side fault injector. It forwards a transfer to
// the real gateway, reads the committed HTTP response, then closes the client
// connection once for the selected transferId to simulate a lost response.
type DropResponseProxy struct {
	listener           net.Listener
	target, transferID string
	delay              time.Duration
	dropped            atomic.Bool
	operationID        atomic.Value
	done               chan struct{}
}

func StartDropResponseProxy(target, transferID string, delay time.Duration) (*DropResponseProxy, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	p := &DropResponseProxy{listener: l, target: target, transferID: transferID, delay: delay, done: make(chan struct{})}
	go p.serve()
	return p, nil
}
func (p *DropResponseProxy) URL() string   { return "http://" + p.listener.Addr().String() }
func (p *DropResponseProxy) Dropped() bool { return p.dropped.Load() }
func (p *DropResponseProxy) OperationID() string {
	if value := p.operationID.Load(); value != nil {
		return value.(string)
	}
	return ""
}
func (p *DropResponseProxy) Close() error { return p.listener.Close() }
func (p *DropResponseProxy) serve() {
	for {
		c, err := p.listener.Accept()
		if err != nil {
			return
		}
		go p.handle(c)
	}
}
func (p *DropResponseProxy) handle(client net.Conn) {
	defer client.Close()
	reader := bufio.NewReader(client)
	req, err := http.ReadRequest(reader)
	if err != nil {
		return
	}
	defer req.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(req.Body, 1<<20))
	req.Body = io.NopCloser(bytes.NewReader(body))
	var payload struct {
		TransferID string `json:"transferId"`
	}
	_ = json.Unmarshal(body, &payload)
	upstream, err := net.Dial("tcp", p.target)
	if err != nil {
		return
	}
	defer upstream.Close()
	req.RequestURI = ""
	req.Close = true
	req.Header.Set("Connection", "close")
	if err = req.Write(upstream); err != nil {
		return
	}
	response, err := http.ReadResponse(bufio.NewReader(upstream), req)
	if err != nil {
		return
	}
	responseBody, err := io.ReadAll(response.Body)
	if err != nil {
		return
	}
	response.Body = io.NopCloser(bytes.NewReader(responseBody))
	dump, err := httputil.DumpResponse(response, true)
	if err != nil {
		return
	}
	if req.URL.Path != "" && strings.HasSuffix(req.URL.Path, "/transfers") && payload.TransferID == p.transferID && response.StatusCode >= 200 && response.StatusCode < 300 && p.dropped.CompareAndSwap(false, true) {
		var result struct {
			OperationID string `json:"operationId"`
		}
		if json.Unmarshal(responseBody, &result) == nil {
			p.operationID.Store(result.OperationID)
		}
		time.Sleep(p.delay)
		close(p.done)
		return
	}
	_, _ = client.Write(dump)
}
func (p *DropResponseProxy) AssertDropped() error {
	if !p.Dropped() {
		return fmt.Errorf("response drop failpoint did not fire for transferId %s", p.transferID)
	}
	return nil
}
func (p *DropResponseProxy) WaitDropped(timeout time.Duration) error {
	select {
	case <-p.done:
		return nil
	case <-time.After(timeout):
		return fmt.Errorf("response drop failpoint did not complete for transferId %s", p.transferID)
	}
}
