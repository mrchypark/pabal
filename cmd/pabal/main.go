package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/mrchypark/pabal"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	dataDir := strings.TrimSpace(os.Getenv("PABAL_DATA_DIR"))
	if dataDir == "" {
		dataDir = ".pabal/rhiza"
	}
	store, err := pabal.OpenRhizaFromEnv(ctx, dataDir)
	if err != nil {
		log.Fatalf("open rhiza store: %v", err)
	}
	defer func() {
		if err := store.Close(); err != nil {
			log.Printf("close rhiza store: %v", err)
		}
	}()

	archiveCfg := pabal.ArchiveConfigFromEnv()
	blobs, err := pabal.OpenBlobStoreFromEnv()
	if err != nil {
		log.Fatalf("init blob store: %v", err)
	}
	agent, err := pabal.OpenAgentInvokerFromEnv()
	if err != nil {
		log.Fatalf("init agent invoker: %v", err)
	}

	var streamTicketTTL time.Duration
	if raw := strings.TrimSpace(os.Getenv("PABAL_STREAM_TICKET_TTL")); raw != "" {
		d, dErr := time.ParseDuration(raw)
		if dErr != nil || d <= 0 {
			log.Fatalf("invalid PABAL_STREAM_TICKET_TTL %q", raw)
		}
		streamTicketTTL = d
	}

	srv, err := pabal.NewServer(pabal.ServerConfig{
		Rhiza:              store,
		Blobs:              blobs,
		Authorizer:         pabal.TrustedHeaderAuthorizer{},
		Agent:              agent,
		Archive:            archiveCfg,
		InviteURLPrefix:    strings.TrimSpace(os.Getenv("PABAL_INVITE_URL_PREFIX")),
		GuestCookieName:    strings.TrimSpace(os.Getenv("PABAL_GUEST_COOKIE_NAME")),
		GuestTokenHeader:   strings.TrimSpace(os.Getenv("PABAL_GUEST_TOKEN_HEADER")),
		StreamTicketSecret: strings.TrimSpace(os.Getenv("PABAL_STREAM_TICKET_SECRET")),
		StreamTicketTTL:    streamTicketTTL,
		StreamURLPrefix:    strings.TrimSpace(os.Getenv("PABAL_STREAM_URL_PREFIX")),
	})
	if err != nil {
		log.Fatalf("init pabal server: %v", err)
	}
	defer srv.Close()

	go pabal.RunAutoArchiveWorker(ctx, srv.Store, blobs, archiveCfg)

	addr := strings.TrimSpace(os.Getenv("PABAL_ADDR"))
	if addr == "" {
		addr = "0.0.0.0:8082"
	}
	httpServer := &http.Server{
		Addr:              addr,
		Handler:           srv.Handler(true),
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpServer.Shutdown(shutdownCtx)
	}()

	log.Printf("pabal listening on http://%s", addr)
	if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("pabal server: %v", err)
	}
}
