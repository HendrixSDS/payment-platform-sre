# Payment Reliability Lab — local infrastructure (Giai đoạn 1)
#
#   make up          start PostgreSQL + RabbitMQ (waits for healthchecks)
#   make down        stop containers (keeps volumes)
#   make reset       down -v (wipe volumes) then up again (re-runs migrations+seed)
#   make logs        follow logs of both services
#   make smoke-test  run 001_init.sql + smoke_test.sql on a throwaway DB
#   make invariants  run the 5 invariant checks of DESIGN.md section 8
#   make test        run the pytest integration suite (in a python:3.12 container)
#   make chaos       run the 5 chaos scenarios sequentially (chaos-tests/)

COMPOSE_FILE := infra/local/docker-compose.yml
# Pick up a root .env (user overrides) when present; harmless when absent.
COMPOSE_ENV := $(if $(wildcard .env),--env-file .env,)
COMPOSE := docker compose -f $(COMPOSE_FILE) $(COMPOSE_ENV)

POSTGRES_USER ?= payment
POSTGRES_DB ?= payment
SMOKE_DB := payment_smoke

# psql inside the postgres container, against the main application DB.
PSQL_MAIN := $(COMPOSE) exec -T postgres psql -X -v ON_ERROR_STOP=1 -U $(POSTGRES_USER) -d $(POSTGRES_DB)

.PHONY: help up down reset logs smoke-test invariants test chaos

help:
	@echo "Targets:"
	@echo "  make up          Start PostgreSQL + RabbitMQ (wait until healthy)"
	@echo "  make down        Stop containers (volumes are kept)"
	@echo "  make reset       Stop and wipe volumes, then start again (reseeds)"
	@echo "  make logs        Follow logs of both services"
	@echo "  make smoke-test  Run schema smoke test on throwaway DB $(SMOKE_DB)"
	@echo "  make invariants  Run the 5 invariant checks (DESIGN.md section 8)"
	@echo "  make test        Run pytest integration tests (services/payment-core/tests)"
	@echo "  make chaos       Run all 5 chaos scenarios sequentially (chaos-tests/)"

up:
	$(COMPOSE) up -d --build --wait --wait-timeout 180

down:
	$(COMPOSE) down

reset:
	$(COMPOSE) down -v
	$(COMPOSE) up -d --build --wait --wait-timeout 180

logs:
	$(COMPOSE) logs -f

# Integration tests: run pytest inside a throwaway python:3.12 container
# attached to the compose network, so DATABASE_URL / RABBITMQ_URL can
# use the postgres/rabbitmq service names. Postgres + RabbitMQ are
# brought up first if they are not running yet. The suite itself
# truncates/reseeds the business tables before every test (see
# services/payment-core/tests/conftest.py), so it runs against a
# dedicated, recreated payment_test database — never against the live
# `payment` database the stack uses (AUD-P1-02; the fixture refuses a
# non-test DSN as well).
test:
	$(COMPOSE) up -d postgres rabbitmq --wait --wait-timeout 120
	@echo "==> Recreating isolated test database payment_test (AUD-P1-02)"
	@$(COMPOSE) exec -T postgres psql -X -v ON_ERROR_STOP=1 -U $(POSTGRES_USER) -d postgres \
		-c "DROP DATABASE IF EXISTS payment_test;" \
		-c "CREATE DATABASE payment_test;"
	@$(COMPOSE) exec -T postgres psql -X -v ON_ERROR_STOP=1 -U $(POSTGRES_USER) -d payment_test \
		-f /docker-entrypoint-initdb.d/001_init.sql
	docker run --rm --name payment-platform-tests --network payment-platform_default \
		-e DATABASE_URL=postgresql://payment:payment@postgres:5432/payment_test \
		-e RABBITMQ_URL=amqp://guest:guest@rabbitmq:5672/ \
		-v "$(CURDIR)/services/payment-core:/source" -w /source \
		python:3.12-slim \
		sh -c "pip install -q -r requirements.txt pytest pytest-asyncio httpx && python -m pytest tests -v"

# Throwaway DB: apply 001_init.sql, then run smoke_test.sql (ON_ERROR_STOP
# is off inside that file because its EXPECTED ERROR steps must fail).
# psql's stdout (step markers) and stderr (errors) are captured to
# separate files inside the container first: merging them through
# `docker compose exec` interleaves the two streams and can split lines,
# which would make a marker-based ordering check flaky. The stderr file
# is then checked exactly: 10 errors in total, matching the constraint
# each EXPECTED ERROR step is supposed to trip (uq_ledger x1, append-only
# x3, illegal transition x1, immutable fields x1, fk currency x1,
# ledger-not-completed x1, completed-without-ledger x1, non-negative
# balance x1). Any other error -- e.g. in an EXPECTED OK step -- changes
# those counts and fails the target.
smoke-test:
	@echo "==> (1/3) Creating throwaway database $(SMOKE_DB)"
	@$(COMPOSE) exec -T postgres psql -X -v ON_ERROR_STOP=1 -U $(POSTGRES_USER) -d postgres \
		-c "DROP DATABASE IF EXISTS $(SMOKE_DB);" \
		-c "CREATE DATABASE $(SMOKE_DB);"
	@echo "==> (2/3) Applying db/migrations/001_init.sql"
	@out=`$(COMPOSE) exec -T postgres psql -X -v ON_ERROR_STOP=1 -U $(POSTGRES_USER) -d $(SMOKE_DB) \
		-f /docker-entrypoint-initdb.d/001_init.sql 2>&1`; status=$$?; \
	printf '%s\n' "$$out"; \
	if [ $$status -ne 0 ]; then echo "smoke-test: FAIL - 001_init.sql exited with $$status"; exit 1; fi
	@echo "==> (3/3) Running db/tests/smoke_test.sql and checking EXPECTED OK / EXPECTED ERROR steps"
	@tmp=`mktemp`; trap 'rm -f $$tmp' EXIT; \
	$(COMPOSE) exec -T postgres sh -c 'psql -X -v ON_ERROR_STOP=off -U $(POSTGRES_USER) -d $(SMOKE_DB) \
		-f /tests/smoke_test.sql > /tmp/smoke.out 2> /tmp/smoke.err; s=$$?; \
		echo "__PSQL_EXIT__=$$s"; echo "__STDOUT_BEGIN__"; cat /tmp/smoke.out; \
		echo "__STDERR_BEGIN__"; cat /tmp/smoke.err' > $$tmp 2>&1; status=$$?; cat $$tmp; \
	if [ $$status -ne 0 ]; then echo "smoke-test: FAIL - could not run smoke_test.sql (exit $$status)"; exit 1; fi; \
	awk '/^__PSQL_EXIT__=/ { sub(/^__PSQL_EXIT__=/, ""); exitv=$$0 } \
		/^__STDERR_BEGIN__/ { section="stderr"; next } \
		section != "stderr" { if (/EXPECTED OK/) okmark++; if (/EXPECTED ERROR/) errmark++; if (/^REAPER INSERTED: 1$$/) c_reaper++; next } \
		/ERROR:/ { total++ } \
		/uq_ledger_tx_entry_type/ { c_uq++ } \
		/table is append-only/ { c_append++ } \
		/illegal status transition/ { c_trans++ } \
		/business fields are immutable/ { c_immut++ } \
		/fk_tx_destination/ { c_fk++ } \
		/ledger entries exist but transaction/ { c_notcompleted++ } \
		/marked COMPLETED without valid balanced ledger entries/ { c_noledger++ } \
		/ck_accounts_non_negative/ { c_ck++ } \
		END { \
			printf "smoke-test: psql exit=%s, EXPECTED OK markers=%d, EXPECTED ERROR markers=%d, reaper rows=%d\n", exitv, okmark, errmark, c_reaper; \
			printf "smoke-test: errors total=%d (uq_ledger=%d append-only=%d illegal-transition=%d immutable=%d fk-currency=%d ledger-not-completed=%d completed-without-ledger=%d non-negative=%d)\n", \
				total, c_uq, c_append, c_trans, c_immut, c_fk, c_notcompleted, c_noledger, c_ck; \
			if (exitv != 0 || okmark < 11 || errmark < 8 || total != 10 || c_uq != 1 || c_append != 3 \
				|| c_trans != 1 || c_immut != 1 || c_fk != 1 || c_notcompleted != 1 || c_noledger != 1 || c_ck != 1 \
				|| c_reaper != 1) exit 1 \
		}' $$tmp || \
		{ echo "smoke-test: FAIL - unexpected ERROR(s) or missing EXPECTED ERROR(s), see counts above (database $(SMOKE_DB) kept for inspection)"; exit 1; }; \
	echo "smoke-test: all EXPECTED OK steps passed without errors, all 10 EXPECTED ERROR steps failed with the right constraint"; \
	$(COMPOSE) exec -T postgres psql -X -v ON_ERROR_STOP=1 -U $(POSTGRES_USER) -d postgres \
		-c "DROP DATABASE IF EXISTS $(SMOKE_DB);"; \
	echo "smoke-test: PASS (throwaway database dropped)"

# The 5 invariants of DESIGN.md section 8, run against the main DB.
# #1 v_account_balance_mismatch empty, #2 total balance = 0,
# #3 v_ledger_orphans empty, #4 v_stuck_transactions empty,
# #5 no outbox unpublished for > 5 minutes.
invariants:
	@echo "==> Invariant checks (DESIGN.md section 8) on database $(POSTGRES_DB)"
	@fail=0; \
	check() { \
		desc="$$1"; expected="$$2"; actual="$$3"; \
		if [ "$$actual" = "$$expected" ]; then \
			printf '  OK    %s (= %s)\n' "$$desc" "$$actual"; \
		else \
			printf '  FAIL  %s (expected %s, got %s)\n' "$$desc" "$$expected" "$$actual"; fail=1; \
		fi; \
	}; \
	v1=`$(PSQL_MAIN) -At -c "SELECT count(*) FROM v_account_balance_mismatch;"` || exit 1; \
	check "#1 balance cache = ledger (v_account_balance_mismatch rows)" 0 "$$v1"; \
	v2=`$(PSQL_MAIN) -At -c "SELECT COALESCE(sum(balance_minor), 0) FROM accounts;"` || exit 1; \
	check "#2 total balance of all accounts" 0 "$$v2"; \
	v3=`$(PSQL_MAIN) -At -c "SELECT count(*) FROM v_ledger_orphans;"` || exit 1; \
	check "#3 COMPLETED <=> exactly 2 ledger entries (v_ledger_orphans rows)" 0 "$$v3"; \
	v4=`$(PSQL_MAIN) -At -c "SELECT count(*) FROM v_stuck_transactions;"` || exit 1; \
	check "#4 no stuck transactions (v_stuck_transactions rows)" 0 "$$v4"; \
	v5=`$(PSQL_MAIN) -At -c "SELECT count(*) FROM outbox_events WHERE published_at IS NULL AND created_at < now() - interval '5 minutes';" ` || exit 1; \
	check "#5 outbox unpublished for > 5 minutes" 0 "$$v5"; \
	if [ $$fail -ne 0 ]; then echo "invariants: FAIL"; exit 1; fi; \
	echo "invariants: PASS (all 5 invariants hold)"

# Chaos suite (DESIGN.md sections 8 & 11, chaos-tests/): brings the stack
# up, then runs the five scenarios sequentially. Each scenario resets
# the DB to the clean seed state first and finishes with
# chaos-tests/scenarios/assert_invariants.sh (04 uses --allow-dlq), so a
# green run means every fault was absorbed with all invariants intact.
# 03 (zombie worker) dominates the runtime (~1-2 min: a real 35s freeze
# plus a 30s lease expiry); the whole suite takes roughly 2-3 minutes.
chaos:
	@$(COMPOSE) up -d --wait --wait-timeout 180
	@echo "==> chaos 1/5: network retry / idempotency (DESIGN.md 4.1, 11 #1)"
	./chaos-tests/scenarios/01_network_retry.sh
	@echo "==> chaos 2/5: RabbitMQ outage / outbox (DESIGN.md 4.2, 11 #2)"
	./chaos-tests/scenarios/02_rabbitmq_outage.sh
	@echo "==> chaos 3/5: zombie worker / fencing (DESIGN.md 4.3, 11 #3b)"
	./chaos-tests/scenarios/03_zombie_worker.sh
	@echo "==> chaos 4/5: poison message / DLQ (DESIGN.md 4.4, 11 #4)"
	./chaos-tests/scenarios/04_poison_message.sh
	@echo "==> chaos 5/5: provider timeout / UNKNOWN (DESIGN.md 6, 11 #5)"
	./chaos-tests/scenarios/05_provider_timeout.sh
	@echo "chaos: PASS - all 5 scenarios absorbed their fault with invariants intact"
