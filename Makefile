CC      := gcc
CFLAGS  := -std=c11 -D_POSIX_C_SOURCE=200809L -Wall -Wextra -pthread -Iinclude
LDFLAGS := -pthread -lrt -lm

SRCS_LP := src/main.c src/coordinator.c src/ipc.c \
           src/bounded_buffer.c src/worker.c src/stubs_dev.c
OBJS_LP := $(SRCS_LP:.c=.o)

.PHONY: all clean run gen tsan valgrind

all: loggen logpulse

loggen: src/loggen.c
	$(CC) $(CFLAGS) -o $@ $< $(LDFLAGS)

logpulse: $(OBJS_LP)
	$(CC) $(CFLAGS) -o $@ $^ $(LDFLAGS)

src/%.o: src/%.c
	$(CC) $(CFLAGS) -c -o $@ $<

tsan: clean
	$(CC) $(CFLAGS) -fsanitize=thread -g -o logpulse_tsan $(SRCS_LP) $(LDFLAGS)

valgrind: logpulse
	mkdir -p data
	touch data/test1.log data/test2.log
	valgrind --leak-check=full --show-leak-kinds=all --track-fds=yes \
		./logpulse -m lote -t 4 data/test1.log data/test2.log

run: logpulse
	mkdir -p data
	touch data/test1.log data/test2.log
	./logpulse -m vivo -t 4 data/test1.log data/test2.log

gen: loggen
	mkdir -p data
	./loggen -n 1000000 -o data/access_1m.log

clean:
	rm -f logpulse logpulse_tsan loggen src/*.o
