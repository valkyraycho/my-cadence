DB_PATH ?= $(CURDIR)/db/cadence.db
MIGRATIONS_PATH ?= $(CURDIR)/history/db/migrations

db-migrate-up:
	mkdir -p "$(dir $(DB_PATH))"
	migrate \
			-source "file://$(MIGRATIONS_PATH)" \
			-database "sqlite3://$(DB_PATH)" \
			up

db-migrate-down:
	migrate \
			-source "file://$(MIGRATIONS_PATH)" \
			-database "sqlite3://$(DB_PATH)" \
			down
