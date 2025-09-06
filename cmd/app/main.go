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

func healthHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

func main() {
	_ = godotenv.Load("configs/dev.env")
	cfg, err := config.Load()
	if err != nil {
		log.Fatal(err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/health", healthHandler)
	// /order/{uid}
	mux.HandleFunc("/order/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		uid := strings.TrimPrefix(r.URL.Path, "/order/")
		if uid == "" {
			http.Error(w, "order id required", http.StatusBadRequest)
			return
		}

		http.Error(w, "not initialized", http.StatusInternalServerError)
	})

	a, err := app.New(cfg, mux)
	if err != nil {
		log.Fatal(err)
	}

	mux.HandleFunc("/order/", func(w http.ResponseWriter, r *http.Request) {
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

		reqCtx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		order, err := a.Repository().GetOrder(reqCtx, uid)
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
	})

	if err := a.Run(); err != nil {
		log.Fatal(err)
	}
}
