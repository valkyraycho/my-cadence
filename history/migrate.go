package history

import (
	"database/sql"
	"embed"
	"errors"

	"github.com/golang-migrate/migrate/v4"
	"github.com/golang-migrate/migrate/v4/database/sqlite3"
	"github.com/golang-migrate/migrate/v4/source/iofs"
)

//go:embed db/migrations/*.sql
var migrationFiles embed.FS

func Migrate(db *sql.DB) error {
	sourceDriver, err := iofs.New(migrationFiles, "db/migrations")
	if err != nil {
		return err
	}

	dbDriver, err := sqlite3.WithInstance(db, &sqlite3.Config{})
	if err != nil {
		return err
	}

	migrator, err := migrate.NewWithInstance("embedded", sourceDriver, "sqlite3", dbDriver)
	if err != nil {
		return err
	}

	defer migrator.Close() //nolint:errcheck

	err = migrator.Up()
	if errors.Is(err, migrate.ErrNoChange) {
		return nil
	}
	return err
}
