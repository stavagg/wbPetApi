package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib" // регистрируем драйвер
	"github.com/joho/godotenv"
	"github.com/stavagg/wbPetApi/internal/cache"
	"github.com/stavagg/wbPetApi/internal/kafka"
	"github.com/stavagg/wbPetApi/internal/repository"
)

func healthHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

func main() {
	// 1) Загружаем .env
	if err := godotenv.Load("configs/dev.env"); err != nil {
		log.Println("No .env file found, using environment variables")
	}

	// 2) Читаем DSN
	dsn := os.Getenv("POSTGRES_DSN")
	log.Printf("Effective DSN: %q\n", dsn)
	if dsn == "" {
		log.Print("No postgres DSN provided")
		os.Exit(1)
	}

	// 3) Подключение к БД
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		log.Fatalf("Failed to open DB connection: %v", err)
	}
	defer db.Close()

	db.SetMaxOpenConns(10)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(30 * time.Minute)
	db.SetConnMaxIdleTime(5 * time.Minute)

	// 4) Проверяем соединение
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		log.Fatalf("DB ping failed: %v", err)
	}
	log.Println("DB connected")

	// 5) Репозиторий
	repo := repository.New(db)
	cache := cache.New()

	brokers := os.Getenv("KAFKA_BROKERS") // "localhost:9092"
	topic := os.Getenv("KAFKA_TOPIC")     // "orders"
	group := os.Getenv("KAFKA_GROUP_ID")  // "orders-consumer-1"
	if brokers == "" || topic == "" || group == "" {
		log.Println("Kafka env not set completely, skipping consumer start")
	} else {
		cfg := kafka.Config{
			Brokers: strings.Split(brokers, ","),
			Topic:   topic,
			GroupID: group,
		}
		cons := kafka.NewConsumer(cfg, repo, cache)
		go func() {
			if err := cons.Run(context.Background()); err != nil {
				log.Printf("Kafka consumer stopped: %v", err)
			}
		}()
	}
	// 6) Роуты

	mux := http.NewServeMux()

	// health
	mux.HandleFunc("/health", healthHandler)

	// API: GET /order/{uid}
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

		if o, ok := cache.Get(uid); ok {
			log.Printf("cache hit: %s", uid)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(o)
			return
		}

		log.Printf("cache miss: %s", uid)

		reqCtx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()

		order, err := repo.GetOrder(reqCtx, uid)
		if err != nil {
			if errors.Is(err, repository.ErrNotFound) {
				http.Error(w, "order not found", http.StatusNotFound)
				return
			}
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}

		cache.Set(uid, order)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(order)
	})

	// Статика: раздаём папку web (index.html открывается по /)
	mux.Handle("/", http.FileServer(http.Dir("web")))

	// 7) Старт сервера
	port := os.Getenv("HTTP_PORT")
	if port == "" {
		port = "8081"
	}

	srv := &http.Server{
		Addr:         ":" + port,
		Handler:      mux,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	log.Printf("Starting server on: %s\n", port)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}

}
