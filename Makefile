CC = gcc
CFLAGS = -std=c11 -Wall -Wextra -Iinclude

all: loggen

loggen: src/loggen.c
	$(CC) $(CFLAGS) -o loggen src/loggen.c

test/parser_test: src/parser.c test/parser_test.c include/metrics.h
	$(CC) $(CFLAGS) -o test/parser_test src/parser.c test/parser_test.c -lm

test: test/parser_test
	./test/parser_test data/access_1m.log

gen: loggen
	mkdir -p data
	./loggen -n 1000000 -o data/access_1m.log

clean:
	rm -f loggen test/parser_test

.PHONY: all test gen clean
