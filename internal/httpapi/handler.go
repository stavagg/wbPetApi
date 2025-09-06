package httpapi

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/stavagg/wbPetApi/internal/cache"
	"github.com/stavagg/wbPetApi/internal/repository"
)

func RegisterRoutes(mux *http.ServeMux, repo repository.OrderRepository, cache cache.OrderCache) {
	mux.HandleFunc("/order/", func(w http.ResponseWriter, r *http.Request) {
		uid := strings.TrimPrefix(r.URL.Path, "/order/")
		if uid == "" {
			http.Error(w, "missing order UID", http.StatusBadRequest)
			return
		}

		if order, ok := cache.Get(uid); ok {
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(order)
			return
		}

		order, err := repo.GetOrder(r.Context(), uid)
		if err != nil {
			http.Error(w, "order not found", http.StatusNotFound)
			return
		}

		cache.Set(uid, order)

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(order)
	})
}
