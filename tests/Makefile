COMMA := ,
# tests/Makefile - Pruebas del Integrante 2 (búfer, pool de hilos y worker_main)
# Uso desde la raíz del repo:  make -C tests test | tsan | asan | valgrind | bench-bin
# No toca el Makefile principal (Int. 3). Usa un IPC simulado (ipc_mock.c) para no
# depender de src/ipc.c ni de src/coordinator.c.

CC      ?= gcc
CFLAGS  := -std=c11 -D_POSIX_C_SOURCE=200809L -Wall -Wextra -g -O2 -pthread -I../include
LDLIBS  := -pthread -lrt

BUILD   := build
CORE    := ../src/bounded_buffer.c ../src/worker.c ../src/logacc_stub.c

.PHONY: all test tsan asan valgrind bench-bin clean
all: test

$(BUILD):
	mkdir -p $(BUILD)

# $(1)=nombre  $(2)=fuentes  $(3)=flags extra
define BIN
$(BUILD)/$(1): $(2) | $(BUILD)
	$(CC) $(CFLAGS) $(3) $(2) -o $$@ $(LDLIBS)
endef

TESTS := test_bounded_buffer test_worker test_worker_main
SRC_test_bounded_buffer := test_bounded_buffer.c ../src/bounded_buffer.c
SRC_test_worker         := test_worker.c $(CORE) ipc_mock.c
SRC_test_worker_main    := test_worker_main.c $(CORE) ipc_mock.c

$(foreach t,$(TESTS),$(eval $(call BIN,$(t),$(SRC_$(t)),)))
$(foreach t,$(TESTS),$(eval $(call BIN,tsan_$(t),$(SRC_$(t)),-fsanitize=thread)))
$(foreach t,$(TESTS),$(eval $(call BIN,asan_$(t),$(SRC_$(t)),-fsanitize=address$(COMMA)undefined)))
$(eval $(call BIN,bench_worker,bench_worker.c $(CORE) ipc_mock.c,-O2))

test: $(TESTS:%=$(BUILD)/%)
	@for t in $(TESTS); do ./$(BUILD)/$$t || exit 1; done

tsan: $(TESTS:%=$(BUILD)/tsan_%)
	@for t in $(TESTS); do TSAN_OPTIONS="halt_on_error=1 exitcode=66" ./$(BUILD)/tsan_$$t || exit 1; done

asan: $(TESTS:%=$(BUILD)/asan_%)
	@for t in $(TESTS); do ./$(BUILD)/asan_$$t || exit 1; done

valgrind: $(TESTS:%=$(BUILD)/%)
	@for t in $(TESTS); do valgrind --leak-check=full --error-exitcode=1 ./$(BUILD)/$$t || exit 1; done

bench-bin: $(BUILD)/bench_worker

clean:
	rm -rf $(BUILD)
