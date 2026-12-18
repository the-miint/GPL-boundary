// A test producer for the Worker host (../PROTOCOL.md): a C client whose
// pthreads post requests through mailboxes in the program's own memory, the
// host's region, as a C or C++ client in DuckDB's memory would. It is built
// with emscripten (-pthread) by scripts/check-wasm.sh, and driven by
// producer-worker.js: JavaScript writes the jobs, `gbp_run` runs them on
// pthreads and returns at once, and JavaScript reads what each job saw once
// the run's `finished` count says every thread is done.
//
// It follows the protocol from its document alone: the layout below is the
// document's tables.

#include <emscripten/emscripten.h>
#include <emscripten/eventloop.h>
#include <emscripten/heap.h>
#include <emscripten/threading.h>
#include <limits.h>
#include <pthread.h>
#include <stdalign.h>
#include <stdatomic.h>
#include <stddef.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

// A mailbox's states.
enum { FREE, POSTED, SIZED, BUFFERED, DONE, FAILED, CANCELLED };
// The header's `head` once the host has failed or closed.
#define HEAD_CLOSED 1u
#define MAX_OUTPUTS 8
// An offset no region holds: summed with any length, it is past 4 GiB.
#define OUTSIDE 0xffffffc0u
// The header's magic and the protocol's version this producer speaks.
#define HOST_MAGIC 0x48574247u
#define HOST_VERSION 1u
// gbp_run's answer for a header of another magic or version.
#define OTHER_HOST (-1)

typedef struct {
    uint32_t magic;
    uint32_t version;
    _Atomic uint32_t state;
    _Atomic uint32_t heartbeat;
    _Atomic uint32_t head;
    uint32_t failure;
    uint32_t reserved[10];
} header_t;
_Static_assert(sizeof(header_t) == 64, "the header is 64 bytes");
_Static_assert(offsetof(header_t, head) == 16, "head is at 16");

typedef struct {
    alignas(64) _Atomic uint32_t state;
    uint32_t next;
    uint32_t request;
    uint32_t request_length;
    uint32_t payload;
    uint32_t payload_length;
    uint32_t reply_length;
    uint32_t output_count;
    uint32_t failure;
    uint32_t reply;
    struct {
        uint32_t size;
        uint32_t offset;
    } outputs[MAX_OUTPUTS];
    uint32_t reserved[6];
} mailbox_t;
_Static_assert(sizeof(mailbox_t) == 128, "a mailbox is 128 bytes");
_Static_assert(offsetof(mailbox_t, reply) == 36, "reply is at 36");
_Static_assert(offsetof(mailbox_t, outputs) == 40, "the outputs are at 40");

// What a job does with its mailbox.
enum {
    MODE_NORMAL,
    // Cancel as soon as it is posted.
    MODE_CANCEL_POSTED,
    // Cancel once it is sized.
    MODE_CANCEL_SIZED,
    // Once it is sized, wait for the host to move it, without buffering.
    MODE_HOLD,
    // Name a request, a reply or the last output outside the region.
    MODE_REQUEST_OUTSIDE,
    MODE_REPLY_OUTSIDE,
    MODE_OUTPUT_OUTSIDE,
    // Push it with a `next` that is not a mailbox: outside the region, not a
    // multiple of 64, or the mailbox itself (a list that comes back).
    MODE_NEXT_OUTSIDE,
    MODE_NEXT_UNALIGNED,
    MODE_NEXT_SELF,
    // Cancel it, still posted, once the job it is posted after is sized.
    MODE_CANCEL_QUEUED,
};

// How a job ended.
enum { OUTCOME_NONE, OUTCOME_DONE, OUTCOME_FAILED, OUTCOME_REFUSED, OUTCOME_TIMEOUT };

// A job: JavaScript sets the request (and the payload), the mode, and
// optionally a mailbox of its own and a job that must be posted first; the
// run sets the rest, and leaves the mailbox it allocates (once DONE or
// FAILED), the reply and the outputs for JavaScript to free. Every field is 4
// bytes (producer-worker.js reads them by offset).
typedef struct {
    const uint8_t *request;
    uint32_t request_length;
    const uint8_t *payload;
    uint32_t payload_length;
    uint32_t mode;
    // 0 for one the run allocates.
    mailbox_t *mailbox;
    // 1 + the index of a job to post this one after, or 0.
    uint32_t after;
    _Atomic uint32_t posted;
    uint32_t outcome;
    uint32_t failure;
    // The state a cancel was made from.
    uint32_t cancelled_at;
    uint8_t *reply;
    uint32_t reply_length;
    uint32_t output_count;
    struct {
        uint8_t *data;
        uint32_t size;
    } outputs[MAX_OUTPUTS];
    // 1 + how many of the run's jobs were done before it.
    uint32_t done_order;
} job_t;
_Static_assert(sizeof(job_t) == 124, "a job is 124 bytes");
_Static_assert(offsetof(job_t, outputs) == 56, "a job's outputs are at 56");

typedef struct {
    header_t *header;
    job_t *jobs;
    uint32_t count;
    uint32_t threads;
    uint32_t timeout_ms;
    _Atomic uint32_t next;
    // Threads done: a futex word JavaScript waits on.
    _Atomic uint32_t finished;
    // Jobs done.
    _Atomic uint32_t done;
} run_t;
_Static_assert(sizeof(run_t) == 32, "a run is 32 bytes");

static uint32_t offset_of(const void *pointer) { return (uint32_t)(uintptr_t)pointer; }

// The `next` a job's mode gives its mailbox in place of `old`.
static uint32_t next_for(uint32_t mode, mailbox_t *mailbox, uint32_t old) {
    switch (mode) {
    case MODE_NEXT_OUTSIDE:
        return OUTSIDE;
    case MODE_NEXT_UNALIGNED:
        // Inside the mailbox, where `next` would be its `reply` (0 as it is
        // posted): followed, the list would end there.
        return offset_of(mailbox) + 32;
    case MODE_NEXT_SELF:
        return offset_of(mailbox);
    default:
        return old;
    }
}

// Push `mailbox` on the host's list and wake the coordinator: 0 if the host
// has failed or closed (the push is refused). Its `next` is the one `mode`
// gives.
static int push_linked(header_t *header, mailbox_t *mailbox, uint32_t mode) {
    uint32_t old = atomic_load(&header->head);
    do {
        if (old == HEAD_CLOSED) {
            return 0;
        }
        mailbox->next = next_for(mode, mailbox, old);
    } while (!atomic_compare_exchange_weak(&header->head, &old, offset_of(mailbox)));
    emscripten_futex_wake(&header->head, INT_MAX);
    return 1;
}

static int push(header_t *header, mailbox_t *mailbox) { return push_linked(header, mailbox, MODE_NORMAL); }

// Wait while the mailbox's state is `state`, until `deadline`: the state
// then (`state` again on a timeout).
static uint32_t wait_while(mailbox_t *mailbox, uint32_t state, double deadline) {
    for (;;) {
        uint32_t now = atomic_load(&mailbox->state);
        if (now != state) {
            return now;
        }
        double left = deadline - emscripten_get_now();
        if (left <= 0) {
            return state;
        }
        emscripten_futex_wait(&mailbox->state, state, left < 100 ? left : 100);
    }
}

// Move the mailbox from `from` to `to`: the state it was in, `from` if it
// moved.
static uint32_t move(mailbox_t *mailbox, uint32_t from, uint32_t to) {
    uint32_t expected = from;
    atomic_compare_exchange_strong(&mailbox->state, &expected, to);
    return expected;
}

static void free_outputs(job_t *job) {
    free(job->reply);
    job->reply = NULL;
    for (uint32_t i = 0; i < MAX_OUTPUTS; i++) {
        free(job->outputs[i].data);
        job->outputs[i].data = NULL;
    }
}

// Allocate the reply's and the outputs' buffers and name them in the
// mailbox: 0 if one cannot be allocated.
static int buffer(job_t *job, mailbox_t *mailbox) {
    job->reply_length = mailbox->reply_length;
    job->output_count = mailbox->output_count;
    job->reply = malloc(job->reply_length);
    if (job->reply == NULL) {
        return 0;
    }
    mailbox->reply = job->mode == MODE_REPLY_OUTSIDE ? OUTSIDE : offset_of(job->reply);
    for (uint32_t i = 0; i < job->output_count && i < MAX_OUTPUTS; i++) {
        uint32_t size = mailbox->outputs[i].size;
        job->outputs[i].size = size;
        // An output of size 0 still has an offset.
        job->outputs[i].data = malloc(size > 0 ? size : 1);
        if (job->outputs[i].data == NULL) {
            free_outputs(job);
            return 0;
        }
        int outside = job->mode == MODE_OUTPUT_OUTSIDE && i + 1 == job->output_count;
        mailbox->outputs[i].offset = outside ? OUTSIDE : offset_of(job->outputs[i].data);
    }
    return 1;
}

// Cancel from `from` (POSTED or SIZED): the state the mailbox is in after.
static uint32_t cancel(header_t *header, job_t *job, mailbox_t *mailbox, uint32_t from) {
    uint32_t was = move(mailbox, from, CANCELLED);
    if (was != from) {
        return was;
    }
    job->cancelled_at = from;
    // From SIZED the mailbox is off the list: pushed, the host sees it. A
    // refused push means the host has failed or closed, and fails it.
    if (from == SIZED) {
        push(header, mailbox);
    }
    return CANCELLED;
}

static void run_job(run_t *run, job_t *job) {
    header_t *header = run->header;
    double deadline = emscripten_get_now() + run->timeout_ms;
    if (job->after > 0) {
        job_t *first = &run->jobs[job->after - 1];
        while (atomic_load(&first->posted) == 0) {
            if (emscripten_get_now() > deadline) {
                job->outcome = OUTCOME_TIMEOUT;
                return;
            }
            emscripten_futex_wait(&first->posted, 0, 10);
        }
    }
    int own = job->mailbox == NULL;
    mailbox_t *mailbox = own ? aligned_alloc(64, sizeof *mailbox) : job->mailbox;
    // A mailbox the run allocates is left for JavaScript to free.
    if (mailbox == NULL) {
        job->outcome = OUTCOME_FAILED;
        return;
    }
    memset(mailbox, 0, sizeof *mailbox);
    job->mailbox = mailbox;
    mailbox->request = job->mode == MODE_REQUEST_OUTSIDE ? OUTSIDE : offset_of(job->request);
    mailbox->request_length = job->request_length;
    mailbox->payload = offset_of(job->payload);
    mailbox->payload_length = job->payload_length;
    atomic_store(&mailbox->state, POSTED);
    if (!push_linked(header, mailbox, job->mode)) {
        atomic_store(&mailbox->state, FREE);
        job->outcome = OUTCOME_REFUSED;
        job->mailbox = NULL;
        if (own) {
            free(mailbox);
        }
        return;
    }
    atomic_store(&job->posted, 1);
    emscripten_futex_wake(&job->posted, INT_MAX);

    uint32_t state = POSTED;
    if (job->mode == MODE_CANCEL_POSTED) {
        state = cancel(header, job, mailbox, POSTED);
    } else if (job->mode == MODE_CANCEL_QUEUED && job->after > 0) {
        // The job before it holds the key's instance until it is done:
        // this one waits behind it.
        mailbox_t *first = run->jobs[job->after - 1].mailbox;
        while (first != NULL && atomic_load(&first->state) == POSTED && emscripten_get_now() < deadline) {
            emscripten_futex_wait(&first->state, POSTED, 10);
        }
        state = cancel(header, job, mailbox, POSTED);
    }
    // Act on the state the mailbox is in, then wait for the host to move it.
    for (;;) {
        if (state == SIZED && job->mode != MODE_HOLD) {
            int cancelling = job->mode == MODE_CANCEL_SIZED || job->mode == MODE_CANCEL_POSTED ||
                             job->mode == MODE_CANCEL_QUEUED;
            if (cancelling || !buffer(job, mailbox)) {
                state = cancel(header, job, mailbox, SIZED);
                continue;
            }
            uint32_t was = move(mailbox, SIZED, BUFFERED);
            if (was != SIZED) {
                state = was;
                continue;
            }
            // A refused push means the host has failed: it fails the mailbox.
            push(header, mailbox);
            state = BUFFERED;
            continue;
        }
        if (state == DONE || state == FAILED) {
            job->done_order = atomic_fetch_add(&run->done, 1) + 1;
            job->outcome = state == DONE ? OUTCOME_DONE : OUTCOME_FAILED;
            job->failure = mailbox->failure;
            if (state == FAILED) {
                free_outputs(job);
            }
            // The mailbox is the producer's again; JavaScript frees it once
            // the run is done (another job may be watching it).
            return;
        }
        uint32_t now = wait_while(mailbox, state, deadline);
        if (now == state) {
            // The host may still write the mailbox and its buffers: they are
            // left to it.
            job->outcome = OUTCOME_TIMEOUT;
            return;
        }
        state = now;
    }
}

static void *runner(void *arg) {
    run_t *run = arg;
    for (;;) {
        uint32_t i = atomic_fetch_add(&run->next, 1);
        if (i >= run->count) {
            break;
        }
        run_job(run, &run->jobs[i]);
    }
    atomic_fetch_add(&run->finished, 1);
    emscripten_futex_wake(&run->finished, INT_MAX);
    return NULL;
}

// A header for the host to write: 64 zeroed bytes at a multiple of 64. The
// program has no main, and JavaScript drives it from here on: its runtime is
// kept alive, or the first pthread to finish would end it (emscripten ends a
// runtime nothing keeps alive as it handles a thread's message), and every
// pthread with it.
EMSCRIPTEN_KEEPALIVE header_t *gbp_header(void) {
    emscripten_runtime_keepalive_push();
    header_t *header = aligned_alloc(64, sizeof *header);
    if (header != NULL) {
        memset(header, 0, sizeof *header);
    }
    return header;
}

// Start `run->threads` threads running the jobs, each taking the next until
// none is left, and return: 0; OTHER_HOST, starting none, for a header of
// another magic or version; or the error of a thread that did not start
// (the run's `finished` count then stops short).
EMSCRIPTEN_KEEPALIVE int gbp_run(run_t *run) {
    if (run->header->magic != HOST_MAGIC || run->header->version != HOST_VERSION) {
        return OTHER_HOST;
    }
    for (uint32_t i = 0; i < run->threads; i++) {
        pthread_t thread;
        int error = pthread_create(&thread, NULL, runner, run);
        if (error != 0) {
            return error;
        }
        pthread_detach(thread);
    }
    return 0;
}

// Grow the memory by allocating `size` bytes, kept: the block, or 0.
EMSCRIPTEN_KEEPALIVE void *gbp_grow(uint32_t size) { return malloc(size); }

// The memory's size in bytes.
EMSCRIPTEN_KEEPALIVE uint32_t gbp_memory_size(void) { return (uint32_t)emscripten_get_heap_size(); }
