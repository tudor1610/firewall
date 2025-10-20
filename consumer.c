// SPDX-License-Identifier: BSD-3-Clause

#include <fcntl.h>
#include <unistd.h>
#include <limits.h>
#include <stdbool.h>
#include <pthread.h>

#include "consumer.h"
#include "ring_buffer.h"
#include "packet.h"
#include "utils.h"

pthread_mutex_t mut;
pthread_cond_t cond;

void consumer_thread(so_consumer_ctx_t *ctx)
{
	so_ring_buffer_t *rb = ctx->producer_rb;

	while (1) {
		so_packet_t pkt;

		if (rb->stop && rb->len == 0)
			break;

		//extract packet
		size_t id = ring_buffer_dequeue(rb, &pkt, PKT_SZ);

		int action = process_packet(&pkt);
		unsigned long hash = packet_hash(&pkt);
		unsigned long timestamp = pkt.hdr.timestamp;

		pthread_mutex_lock(&mut);

		//wait for turn
		for (; id != ctx->producer_rb->next_print; )
			pthread_cond_wait(&cond, &mut);

		ctx->producer_rb->next_print = (ctx->producer_rb->next_print + 1) % (ctx->producer_rb->cap / 256);

		char out_buf[256];
		int len = snprintf(out_buf, sizeof(out_buf), "%s %016lx %lu\n",
							RES_TO_STR(action), hash, timestamp);

		write(ctx->out_fd, out_buf, len);
		//brodcast that the next_print has updatead
		pthread_cond_broadcast(&cond);
		pthread_mutex_unlock(&mut);
	}
}

int create_consumers(pthread_t *tids,
					int num_consumers,
					struct so_ring_buffer_t *rb,
					const char *out_filename)
{
	int out_fd = open(out_filename, O_RDWR | O_CREAT | O_TRUNC, 0666);

	DIE(out_fd < 0, "open");

	pthread_mutex_init(&mut, NULL);

	so_consumer_ctx_t *p = malloc(num_consumers * sizeof(so_consumer_ctx_t));

	for (int i = 0; i < num_consumers; ++i) {
		p[i].producer_rb = rb;
		p[i].out_fd = out_fd;
	}

	for (int i = 0; i < num_consumers; i++)
		pthread_create(&tids[i], NULL, (void *)consumer_thread, (void *)&p[i]);

	return num_consumers;
}
