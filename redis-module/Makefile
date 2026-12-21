REDIS_INCLUDE ?= build
HEADER := $(REDIS_INCLUDE)/redismodule.h
HEADER_SHA256 := f41f019b2da46c1df5a687c2e9d0c46ef6782d236caa6794972fac45eacc9153

.PHONY: all clean build/vdr_tuple.so
all: build/vdr_tuple.so

build/vdr_tuple.so: $(HEADER) | build
	REDIS_INCLUDE="$(abspath $(REDIS_INCLUDE))" cargo build --release -p vdr_redis_module --target-dir ../target
	cp ../target/release/libvdr_redis_module.so $@.tmp
	mv $@.tmp $@

build:
	mkdir -p $@

build/redismodule.h: | build
	curl -fsSL https://raw.githubusercontent.com/redis/redis/7.2.5/src/redismodule.h -o $@.tmp
	echo "$(HEADER_SHA256)  $@.tmp" | sha256sum -c -
	mv $@.tmp $@

clean:
	rm -rf build
