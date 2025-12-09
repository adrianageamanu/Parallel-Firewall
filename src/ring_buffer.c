// SPDX-License-Identifier: BSD-3-Clause

#include "ring_buffer.h"
#include <stdlib.h>
#include <pthread.h>
#include <semaphore.h>

#include "packet.h"

int ring_buffer_init(so_ring_buffer_t *ring, size_t cap)
{
	/* TODO: implement ring_buffer_init */
	ring->data = malloc(cap);
	ring->read_pos = 0;
	ring->write_pos = 0;
	ring->cap = cap;
	ring->len = 0;
	ring->should_stop = 0;
	ring->last_printed = 0;
	ring->order = 1;

	pthread_mutex_init(&ring->read_lock, NULL);
	pthread_mutex_init(&ring->stop_lock, NULL);
	pthread_mutex_init(&ring->consumer_write_lock, NULL);
	pthread_cond_init(&ring->consumer_write_sort_cond, NULL);
	sem_init(&ring->empty_slots, 0, cap / PKT_SZ);
	sem_init(&ring->full_slots, 0, 0);

	return 1;
}

ssize_t ring_buffer_enqueue(so_ring_buffer_t *ring, void *data, size_t size)
{
	/* TODO: implement ring_buffer_enqueue */
	sem_wait(&ring->empty_slots);
	pthread_mutex_lock(&ring->read_lock);
	size_t end_space = ring->cap - ring->write_pos;

	if (size <= end_space) {
		memcpy(ring->data + ring->write_pos, data, size);
		ring->write_pos = (ring->write_pos + size) % ring->cap;
	} else {
		memcpy(ring->data + ring->write_pos, data, end_space);
		memcpy(ring->data, (char *)data + end_space, size - end_space);
		ring->write_pos = size - end_space;
	}
	ring->len += size;
	pthread_mutex_unlock(&ring->read_lock);
	sem_post(&ring->full_slots);
	return size;
}

ssize_t ring_buffer_dequeue(so_ring_buffer_t *ring, void *data, size_t size)
{
	sem_wait(&ring->full_slots);

	pthread_mutex_lock(&ring->stop_lock);

	size_t available_pkts = ring->len / PKT_SZ;

	if (available_pkts == 0 && ring->should_stop) {
		pthread_mutex_unlock(&ring->stop_lock);
		sem_post(&ring->full_slots);
		return 0;
	}

	pthread_mutex_unlock(&ring->stop_lock);
	pthread_mutex_lock(&ring->read_lock);

	size_t read_pos = ring->read_pos;

	size_t segment_size = ring->cap - read_pos;

	if (size > segment_size) {
		memcpy((char *)data, ring->data + read_pos, segment_size);
		memcpy((char *)data + segment_size, ring->data, size - segment_size);

	} else {
		memcpy((char *)data, ring->data + read_pos, size);
	}

	ring->read_pos = (read_pos + size) % ring->cap;
	ssize_t order = ring->order;

	ring->order++;
	ring->len -= size;

	pthread_mutex_unlock(&ring->read_lock);

	sem_post(&ring->empty_slots);
	return order;
}

void ring_buffer_destroy(so_ring_buffer_t *ring)
{
	/* TODO: Implement ring_buffer_destroy */
	pthread_mutex_destroy(&ring->read_lock);
	pthread_mutex_destroy(&ring->stop_lock);
	pthread_mutex_destroy(&ring->consumer_write_lock);
	pthread_cond_destroy(&ring->consumer_write_sort_cond);

	sem_destroy(&ring->empty_slots);
	sem_destroy(&ring->full_slots);
	free(ring->data);
}

void ring_buffer_stop(so_ring_buffer_t *ring)
{
	/* TODO: Implement ring_buffer_stop */
	pthread_mutex_lock(&ring->stop_lock);
	ring->should_stop = 1;
	pthread_mutex_unlock(&ring->stop_lock);
}
