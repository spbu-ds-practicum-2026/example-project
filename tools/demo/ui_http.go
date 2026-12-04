package main

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"mime"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"
)

//go:embed web
var consoleFiles embed.FS

func consoleHandler(p *presenter, host string) http.Handler {
	web, _ := fs.Sub(consoleFiles, "web")
	mux := http.NewServeMux()
	jsonReply := func(w http.ResponseWriter, code int, v any) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(v)
	}
	writeError := func(w http.ResponseWriter, code int, message string) {
		jsonReply(w, code, map[string]string{"error": message})
	}
	mux.Handle("GET /", http.FileServer(http.FS(web)))
	mux.HandleFunc("GET /api/state", func(w http.ResponseWriter, _ *http.Request) { jsonReply(w, 200, p.snapshot()) })
	mutation := func(do func(uiCommand) error) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Origin") != "http://"+r.Host {
				writeError(w, 403, "Команда должна поступить со страницы пульта.")
				return
			}
			media, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
			if media != "application/json" {
				writeError(w, 415, "Требуется application/json.")
				return
			}
			dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
			dec.DisallowUnknownFields()
			var cmd uiCommand
			if err := dec.Decode(&cmd); err != nil || dec.Decode(&struct{}{}) != io.EOF {
				writeError(w, 400, "Некорректная команда.")
				return
			}
			if err := do(cmd); err != nil {
				code := 400
				if errors.Is(err, errUIConflict) {
					code = http.StatusConflict
				}
				writeError(w, code, err.Error())
				return
			}
			jsonReply(w, http.StatusAccepted, p.snapshot())
		}
	}
	mux.HandleFunc("POST /api/start", mutation(p.start))
	mux.HandleFunc("POST /api/step", mutation(p.step))
	_, port, _ := net.SplitHostPort(host)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host != host && r.Host != net.JoinHostPort("localhost", port) {
			writeError(w, 403, "Открывайте пульт по его локальному адресу.")
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; connect-src 'self'; object-src 'none'; frame-ancestors 'none'; base-uri 'none'")
		mux.ServeHTTP(w, r)
	})
}

func runConsole(cfg settings, port int) error {
	seen := map[int]bool{}
	for _, p := range []int{port, cfg.gatewayPort, cfg.providerPort} {
		if p < 1 || p > 65535 || seen[p] {
			return errors.New("пульту, Gateway и провайдеру нужны три разных порта от 1 до 65535")
		}
		seen[p] = true
	}
	host := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	ln, err := net.Listen("tcp", host)
	if err != nil {
		return err
	}
	p := newPresenter(cfg, func(ctx context.Context, s settings, mode string) (uiLabDriver, error) {
		return newConsoleLab(ctx, s, mode)
	}, observeConsole)
	server := &http.Server{Handler: consoleHandler(p, host), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 45 * time.Second}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	fmt.Printf("Пульт кошелька: http://%s\nОстановить пульт и его стенд: Ctrl+C\n", host)
	finished := make(chan error, 1)
	go func() { finished <- server.Serve(ln) }()
	select {
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err = server.Shutdown(shutdown)
		cancel()
		if e := <-finished; !errors.Is(e, http.ErrServerClosed) {
			err = errors.Join(err, e)
		}
	case err = <-finished:
	}
	cleanup, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	return errors.Join(err, p.close(cleanup))
}
