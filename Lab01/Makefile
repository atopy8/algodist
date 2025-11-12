CC = gcc
CFLAGS = -pthread -Wall -O2

all: process critical

process: process.c
	$(CC) $(CFLAGS) -o process process.c

critical: critical.c
	$(CC) -o critical critical.c

log_reset:
	> log.txt

clean:
	rm -f process critical log.txt

.PHONY: all clean log_reset	
