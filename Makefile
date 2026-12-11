CC = gcc
CFLAGS = -Wall -Wextra -std=c11 -O2
LDFLAGS = -pthread

all: broker producer consumer

broker: broker.c protocol.h
	$(CC) $(CFLAGS) broker.c -o broker $(LDFLAGS)

producer: producer.c protocol.h
	$(CC) $(CFLAGS) producer.c -o producer $(LDFLAGS)

consumer: consumer.c protocol.h
	$(CC) $(CFLAGS) consumer.c -o consumer $(LDFLAGS)

clean:
	rm -f broker producer consumer *.exe