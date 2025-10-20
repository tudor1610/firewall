// SPDX-License-Identifier: BSD-3-Clause
#include <stdlib.h>
#include <string.h>
#include <semaphore.h>
#include "ring_buffer.h"
#include "packet.h"

int ring_buffer_init(so_ring_buffer_t *ring, size_t cap)
{
	ring->data = malloc(cap);
	if (!ring->data)
		return -1;

	ring->cap = cap;
	ring->len = 0;
	ring->write_pos = 0;
	ring->read_pos = 0;
	ring->stop = 0;
	ring->next_print = 0;

	pthread_mutex_init(&ring->deq_mutex, NULL);

	sem_init(&ring->pk_number, 0, 0);
	sem_init(&ring->empty_space, 0, cap / 256);

	return 0;
}

ssize_t ring_buffer_enqueue(so_ring_buffer_t *ring, void *data, size_t size)
{
	sem_wait(&ring->empty_space);

	size_t space_at_end = ring->cap - ring->write_pos;

	if (size <= space_at_end) {
		memcpy(ring->data + ring->write_pos, data, size);
	} else {
		memcpy(ring->data + ring->write_pos, data, space_at_end);
		memcpy(ring->data, (char *)data + space_at_end, size - space_at_end);
	}

	pthread_mutex_lock(&ring->deq_mutex);
	ring->write_pos = (ring->write_pos + size) % ring->cap;
	ring->len++;

	pthread_mutex_unlock(&ring->deq_mutex);

	sem_post(&ring->pk_number);

	return size;
}

ssize_t ring_buffer_dequeue(so_ring_buffer_t *ring, void *data, size_t size)
{
	sem_wait(&ring->pk_number);

	pthread_mutex_lock(&ring->deq_mutex);

	size_t space_at_end = ring->cap - ring->read_pos;

	if (size <= space_at_end) {
		memcpy(data, ring->data + ring->read_pos, size);
	} else {
		memcpy(data, ring->data + ring->read_pos, space_at_end);
		memcpy((char *)data + space_at_end, ring->data, size - space_at_end);
	}
	int prev_pos = ring->read_pos / 256;

	ring->read_pos = (ring->read_pos + size) % ring->cap;
	ring->len--;

	pthread_mutex_unlock(&ring->deq_mutex);
	sem_post(&ring->empty_space);

	return prev_pos;
}

void ring_buffer_destroy(so_ring_buffer_t *ring)
{
	free(ring->data);
	ring->data = NULL;
	ring->read_pos = ring->write_pos = ring->len = ring->cap = 0;

	pthread_mutex_destroy(&ring->deq_mutex);
	sem_destroy(&ring->pk_number);
	sem_destroy(&ring->empty_space);
}

void ring_buffer_stop(so_ring_buffer_t *ring)
{
	ring->stop = 1;
	for (size_t i = 0; i < ring->cap; ++i)
		sem_post(&ring->pk_number);
}
