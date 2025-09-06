package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strings"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/joho/godotenv"
	"github.com/stavagg/wbPetApi/internal/app"
	"github.com/stavagg/wbPetApi/internal/config"
	"github.com/stavagg/wbPetApi/internal/repository"
)

func serveUI(w http.ResponseWriter, r *http.Request) {
	http.ServeFile(w, r, "web/index.html")
}

func healthHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

func orderHandler(a *app.App) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		uid := strings.TrimPrefix(r.URL.Path, "/order/")
		if uid == "" {
			http.Error(w, "order id required", http.StatusBadRequest)
			return
		}

		if o, ok := a.Cache().Get(uid); ok {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(o)
			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		order, err := a.Repository().GetOrder(ctx, uid)
		if err != nil {
			if errors.Is(err, repository.ErrNotFound) {
				http.Error(w, "order not found", http.StatusNotFound)
				return
			}
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}

		a.Cache().Set(uid, order)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(order)
	}
}

func main() {
	_ = godotenv.Load("configs/dev.env")
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("load config: %v", err)
	}
	log.Printf("Loaded Kafka config – brokers=%v, topic=%q, group=%q",
		cfg.Kafka.Brokers, cfg.Kafka.Topic, cfg.Kafka.GroupID,
	)

	mux := http.NewServeMux()
	mux.HandleFunc("/", serveUI)
	mux.HandleFunc("/health", healthHandler)

	a, err := app.New(cfg, mux)
	if err != nil {
		log.Fatalf("app init: %v", err)
	}

	mux.HandleFunc("/order/", orderHandler(a))

	if err := a.Run(); err != nil {
		log.Fatalf("app run: %v", err)
	}
}
