package app

import (
	"context"
	"database/sql"
	"errors"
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
	db, err := sql.Open("pgx", cfg.Database.DSN)
	if err != nil {
		return nil, err
	}

	db.SetMaxOpenConns(cfg.Database.MaxOpenConns)
	db.SetMaxIdleConns(cfg.Database.MaxIdleConns)
	db.SetConnMaxLifetime(cfg.Database.ConnMaxLifetime)
	db.SetConnMaxIdleTime(cfg.Database.ConnMaxIdleTime)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}

	if cfg.Migrate.Run {
		if err := migrator.Up(db, cfg.Migrate.Path); err != nil {
			_ = db.Close()
			return nil, err
		}
	}

	repo := repository.New(db)
	orderCache := cache.NewWithParams(cfg.Cache.MaxItems, cfg.Cache.TTL)

	var consumer *kafka.Consumer
	if len(cfg.Kafka.Brokers) > 0 && cfg.Kafka.Topic != "" && cfg.Kafka.GroupID != "" {
		consumer = kafka.NewConsumer(kafka.Config{
			Brokers: cfg.Kafka.Brokers,
			Topic:   cfg.Kafka.Topic,
			GroupID: cfg.Kafka.GroupID,
		}, repo, orderCache)
	}

	srv := &http.Server{
		Addr:         ":" + cfg.HTTP.Port,
		Handler:      mux,
		ReadTimeout:  cfg.HTTP.ReadTimeout,
		WriteTimeout: cfg.HTTP.WriteTimeout,
		IdleTimeout:  cfg.HTTP.IdleTimeout,
	}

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
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if a.consumer != nil {
		go func() {
			if err := a.consumer.Run(ctx); err != nil {
				log.Printf("Kafka consumer stopped: %v", err)
			}
		}()
	}

	errCh := make(chan error, 1)
	go func() {
		log.Printf("HTTP listening on %s", a.httpSrv.Addr)
		if err := a.httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := a.httpSrv.Shutdown(shutdownCtx); err != nil {
			log.Printf("HTTP shutdown error: %v", err)
		}
		if a.cache != nil {
			a.cache.Close()
		}
		_ = a.db.Close()
		return nil
	case err := <-errCh:
		if a.cache != nil {
			a.cache.Close()
		}
		_ = a.db.Close()
		return err
	}
}

func (a *App) Repository() *repository.Repository { return a.repo }
func (a *App) Cache() *cache.Cache                { return a.cache }
