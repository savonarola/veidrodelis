HOST := `hostname`
export BUILD_WITHOUT_QUIC := "1"

format:
    mix format

test:
    mix test --trace

test-all:
    mix test --trace --include slow

fuzz:
    docker compose -f test/assets/docker-compose.yml --profile fuzz up -d valkey-fuzz valkey-9 redis-7.2 kafka mqtt postgres
    mix test test/veidrodelis/fuzz_test.exs --include slow --include fuzz
    mix test test/veidrodelis/integration/projections_test.exs --only fuzz

compile:
    mix deps.get
    mix compile

dialyzer: compile
    mix dialyzer

cov: clean
    ./cover.sh slow

cov-serve: cov
    @echo "Coverage report: http://{{HOST}}:8000"
    @cd cover && python3 -m http.server 8000 > /dev/null

clean:
    rm -rf native/vdr_redis_nif/target/*
    rm -rf native/vdr_ts_nif/target/*
    rm -rf priv/native/*
    rm -f *.profraw
    rm -rf cover/*
    rm -f *.plt
    sudo rm -rf benchmark/plots/*.data.old
    sudo rm -rf benchmark/plots/*.data benchmark/plots/*.folded benchmark/plots/*.txt
    mix clean

clean-all: clean
    mix clean --deps

clippy: compile
    cargo clippy --workspace --all-targets --all-features -- -D warnings

dc-start:
    make -C redis-module
    cd test/assets && docker compose up -d

dc-stop:
    cd test/assets && docker compose down -v

dc-restart: dc-stop dc-start

dc-logs:
    cd test/assets && docker compose logs -f

dc-sentinel-start:
    cd test/assets && docker compose -f docker-compose-sentinel.yml up -d

dc-sentinel-stop:
    cd test/assets && docker compose -f docker-compose-sentinel.yml down -v

dc-sentinel-restart: dc-sentinel-stop dc-sentinel-start

dc-sentinel-logs:
    cd test/assets && docker compose -f docker-compose-sentinel.yml logs -f

dc-clean:
    cd test/assets && docker compose down -v --remove-orphans
    cd test/assets && docker compose -f docker-compose-sentinel.yml down -v --remove-orphans

bench-list:
    mix benchmark --list

default_scenario := 'hashes'
duration := '30'
intensity := '50000'
readers := '1'

# Requires: sudo access for perf, perf tools installed
bench-profile scenario=default_scenario:
    ./scripts/bench-profile.sh {{scenario}} {{duration}} {{intensity}} {{readers}}
    @echo "View plots at: http://{{HOST}}:8000"
    python3 -m http.server 8000 -d benchmark/plots/

bench scenario=default_scenario:
    mix benchmark {{scenario}} --duration {{duration}} --intensity {{intensity}} --readers {{readers}}

default_level := 'patch'

bump level=default_level:
    bump2version {{level}}

hex-publish:
    mix hex.publish

docs:
    mix docs
