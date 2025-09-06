package app

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/stavagg/wbPetApi/internal/cache"
	"github.com/stavagg/wbPetApi/internal/config"
	"github.com/stavagg/wbPetApi/internal/kafka"
	"github.com/stavagg/wbPetApi/internal/migrator"
	"github.com/stavagg/wbPetApi/internal/repository"
)

type App struct {
	cfg      *config.Config
	db       *sql.DB
	repo     *repository.Repository
	cache    *cache.Cache
	consumer *kafka.Consumer
	httpSrv  *http.Server
}

func New(cfg *config.Config, mux *http.ServeMux) (*App, error) {
	// STEP1: Open database
	log.Print("STEP1 [app.go]: opening database")
	db, err := sql.Open("pgx", cfg.Database.DSN)
	log.Printf("STEP1 [app.go]: db pointer=%p, err=%v", db, err)
	if err != nil {
		return nil, fmt.Errorf("open database connection: %w", err)
	}

	// STEP2: Configure pool and initial ping
	db.SetMaxOpenConns(cfg.Database.MaxOpenConns)
	db.SetMaxIdleConns(cfg.Database.MaxIdleConns)
	db.SetConnMaxLifetime(cfg.Database.ConnMaxLifetime)
	db.SetConnMaxIdleTime(cfg.Database.ConnMaxIdleTime)

	pingCtx, pingCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer pingCancel()
	log.Print("STEP2 [app.go]: before initial PingContext")
	if err := db.PingContext(pingCtx); err != nil {
		log.Printf("STEP2 [app.go]: after initial PingContext err=%v", err)
		_ = db.Close()
		return nil, fmt.Errorf("ping database: %w", err)
	}
	log.Print("STEP2 [app.go]: after initial PingContext err=<nil>")

	// STEP3: Run migrations
	if cfg.Migrate.Run {
		log.Print("STEP3 [app.go]: before migrator.Up")
		if err := migrator.Up(db, cfg.Migrate.Path); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("migration run: %w", err)
		}
		log.Print("STEP3 [app.go]: after migrator.Up")
	}

	// STEP4: Ping after migrations
	log.Print("STEP4 [app.go]: before PingContext after migrator.Up")
	if err := db.PingContext(context.Background()); err != nil {
		log.Printf("STEP4 [app.go]: after PingContext err=%v", err)
		_ = db.Close()
		return nil, fmt.Errorf("ping database after migrate: %w", err)
	}
	log.Print("STEP4 [app.go]: after PingContext err=<nil>")

	// STEP5: Create repository and cache
	log.Printf("STEP5 [app.go]: creating repository; db pointer=%p", db)
	repo := repository.New(db)
	orderCache := cache.NewWithParams(cfg.Cache.MaxItems, cfg.Cache.TTL)

	// STEP6: Create Kafka consumer
	var consumer *kafka.Consumer
	if len(cfg.Kafka.Brokers) > 0 && cfg.Kafka.Topic != "" && cfg.Kafka.GroupID != "" {
		log.Print("STEP6 [app.go]: creating Kafka consumer")
		consumer = kafka.NewConsumer(kafka.Config{
			Brokers: cfg.Kafka.Brokers,
			Topic:   cfg.Kafka.Topic,
			GroupID: cfg.Kafka.GroupID,
		}, repo, orderCache)
	}

	// STEP7: Prepare HTTP server
	srv := &http.Server{
		Addr:         ":" + cfg.HTTP.Port,
		Handler:      mux,
		ReadTimeout:  cfg.HTTP.ReadTimeout,
		WriteTimeout: cfg.HTTP.WriteTimeout,
		IdleTimeout:  cfg.HTTP.IdleTimeout,
	}

	log.Print("STEP7 [app.go]: New app initialized successfully")
	return &App{
		cfg:      cfg,
		db:       db,
		repo:     repo,
		cache:    orderCache,
		consumer: consumer,
		httpSrv:  srv,
	}, nil
}

func (a *App) Run() error {
	// STEP8: Setup signal context
	log.Print("STEP8 [app.go]: setting up signal handler")
	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// STEP9: Start Kafka consumer on background context
	if a.consumer != nil {
		log.Print("STEP9 [app.go]: starting Kafka consumer")
		go func() {
			if err := a.consumer.Run(context.Background()); err != nil {
				log.Printf("STEP9 [app.go]: Kafka consumer stopped: %v", err)
			}
		}()
	}

	// STEP10: Start HTTP server
	errCh := make(chan error, 1)
	go func() {
		log.Printf("STEP10 [app.go]: HTTP listening on %s", a.httpSrv.Addr)
		if err := a.httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	log.Print("STEP11 [app.go]: entering shutdown select")
	select {
	case <-sigCtx.Done():
		log.Print("STEP11 [app.go]: shutdown signal received")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		a.httpSrv.Shutdown(shutdownCtx)
		if a.cache != nil {
			a.cache.Close()
		}
		log.Print("STEP11 [app.go]: closing database connection")
		a.db.Close()
		return nil
	case err := <-errCh:
		log.Printf("STEP11 [app.go]: HTTP server error: %v", err)
		if a.cache != nil {
			a.cache.Close()
		}
		log.Print("STEP11 [app.go]: closing database connection after error")
		a.db.Close()
		return err
	}
}

func (a *App) Repository() *repository.Repository { return a.repo }
func (a *App) Cache() *cache.Cache                { return a.cache }
