package pgstorage

import (
	"context"
	_ "embed"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pkg/errors"
)

//go:embed schema.sql
var schemaSQL string

type PGstorage struct {
	db *pgxpool.Pool
}

func NewPGStorage(connString string) (*PGstorage, error) {
	config, err := pgxpool.ParseConfig(connString)
	if err != nil {
		return nil, errors.Wrap(err, "ошибка парсинга конфига")
	}

	db, err := pgxpool.NewWithConfig(context.Background(), config)
	if err != nil {
		return nil, errors.Wrap(err, "ошибка подключения")
	}

	storage := &PGstorage{db: db}
	if err := storage.initTables(); err != nil {
		return nil, err
	}
	return storage, nil
}

// initTables применяет schema.sql (все выражения идемпотентны: IF NOT EXISTS / ON CONFLICT).
// Когда схема начнёт меняться, имеет смысл перейти на миграции (goose / golang-migrate).
func (s *PGstorage) initTables() error {
	if _, err := s.db.Exec(context.Background(), schemaSQL); err != nil {
		return errors.Wrap(err, "initialization tables")
	}
	return nil
}

func (s *PGstorage) Close() {
	s.db.Close()
}
