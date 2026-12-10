// Copyright 2026 The HuaTuo Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <inttypes.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include <unistd.h>

static volatile uint64_t sink;

static uint64_t monotonic_ns(void)
{
	struct timespec now;
	if (clock_gettime(CLOCK_MONOTONIC, &now) != 0) {
		perror("clock_gettime");
		exit(EXIT_FAILURE);
	}
	return (uint64_t)now.tv_sec * 1000000000 + now.tv_nsec;
}

static void work_until(uint64_t deadline)
{
	do {
		for (unsigned i = 0; i < 10000; i++)
			sink += i;
	} while (monotonic_ns() < deadline);
}

static void phase_a(uint64_t deadline)
{
	work_until(deadline);
}

static void phase_b(uint64_t deadline)
{
	work_until(deadline);
}

static void run_phase(const char *phase, void (*work)(uint64_t))
{
	uint64_t start = monotonic_ns();
	work(start + 700000000);
	printf("%s %" PRIu64 " %" PRIu64 "\n", phase, start, monotonic_ns());
}

int main(void)
{
	sigset_t start_signal;
	int received;
	sigemptyset(&start_signal);
	sigaddset(&start_signal, SIGUSR1);
	if (sigprocmask(SIG_BLOCK, &start_signal, NULL) != 0) {
		perror("sigprocmask");
		return EXIT_FAILURE;
	}
	setvbuf(stdout, NULL, _IOLBF, 0);
	puts("ready");
	if (sigwait(&start_signal, &received) != 0)
		return EXIT_FAILURE;

	run_phase("A1", phase_a);
	run_phase("B", phase_b);
	run_phase("A2", phase_a);
	puts("done");

	/* Keep process mappings available during the profiler's final drain. */
	for (;;)
		pause();
}
