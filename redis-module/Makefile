CC ?= cc
CFLAGS ?= -O2 -Wall -Wextra
REDIS_INCLUDE ?= build
HEADER := $(REDIS_INCLUDE)/redismodule.h
HEADER_SHA256 := f41f019b2da46c1df5a687c2e9d0c46ef6782d236caa6794972fac45eacc9153

.PHONY: all clean
all: build/vdr_tuple.so

build/vdr_tuple.so: vdr_tuple.c $(HEADER) | build
	$(CC) $(CPPFLAGS) $(CFLAGS) -std=c11 -I$(REDIS_INCLUDE) -fPIC -shared -o $@ $< $(LDFLAGS)

build:
	mkdir -p $@

build/redismodule.h: | build
	curl -fsSL https://raw.githubusercontent.com/redis/redis/7.2.5/src/redismodule.h -o $@.tmp
	echo "$(HEADER_SHA256)  $@.tmp" | sha256sum -c -
	mv $@.tmp $@

clean:
	rm -rf build
