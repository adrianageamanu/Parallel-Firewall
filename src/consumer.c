// SPDX-License-Identifier: BSD-3-Clause

#include <pthread.h>
#include <fcntl.h>
#include <unistd.h>

#include "consumer.h"
#include "ring_buffer.h"
#include "packet.h"
#include "utils.h"

void consumer_thread(so_consumer_ctx_t *ctx)
{
	/* TODO: implement consumer thread */
	char buffer_in[PKT_SZ];
	char buffer_out[PKT_SZ];

	while (1) {
		so_packet_t *current_packet = (so_packet_t *)buffer_in;
		size_t current_order = ring_buffer_dequeue(ctx->producer_rb, current_packet, PKT_SZ);

		if (!current_order)
			break;

		int verdict = process_packet(current_packet);
		unsigned long pkt_hash = packet_hash(current_packet);
		unsigned long pkt_time = current_packet->hdr.timestamp;

		int bytes_written = snprintf(buffer_out, PKT_SZ, "%s %016lx %lu\n", RES_TO_STR(verdict), pkt_hash, pkt_time);

		pthread_mutex_lock(&ctx->producer_rb->consumer_write_lock);

		while (current_order != ctx->producer_rb->last_printed + 1)
			pthread_cond_wait(&ctx->producer_rb->consumer_write_sort_cond, &ctx->producer_rb->consumer_write_lock);

		write(ctx->out_fd, buffer_out, bytes_written);
		ctx->producer_rb->last_printed++;
		pthread_cond_broadcast(&ctx->producer_rb->consumer_write_sort_cond);
		pthread_mutex_unlock(&ctx->producer_rb->consumer_write_lock);
	}
}

int create_consumers(pthread_t *tids,
					 int num_consumers,
					 struct so_ring_buffer_t *rb,
					 const char *out_filename)
{
	int out_fd = open(out_filename, O_WRONLY | O_CREAT | O_TRUNC, 0644);

	for (int i = 0; i < num_consumers; i++) {
		/*
		 * TODO: Launch consumer threads
		 **/
		so_consumer_ctx_t *ctx = malloc(sizeof(so_consumer_ctx_t));

		if (!ctx)
			continue;

		ctx->producer_rb = rb;
		ctx->out_fd = out_fd;

		pthread_create(&tids[i], NULL, (void *)consumer_thread, ctx);
	}

	return num_consumers;
}
