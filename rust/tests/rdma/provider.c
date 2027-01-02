/* A substitute for libibverbs and libmlx5 in tests/rdma.py. It has no RDMA
 * hardware behind it. Registered memory can only be reached through this
 * process's Unix socket, with the key, bounds and state checks of a real
 * adapter. Compile with -DVERBS or -DMLX5. Offsets are those of
 * crates/spt-driver-rdma/tests/abi.c, which checks them against rdma-core. */
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

#define FIELD(type, base, offset) (*(type *)((char *)(base) + (offset)))

/* One line per event, shared by every process of a run. */
__attribute__((unused)) static void note(const char *event, unsigned long value) {
    const char *dir = getenv("SPT_RDMA_FIXTURE");
    char path[4096], line[128];
    if (!dir || snprintf(path, sizeof path, "%s/events", dir) >= (int)sizeof path) abort();
    int fd = open(path, O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0600);
    int n = snprintf(line, sizeof line, "%d %s %lu\n", (int)getpid(), event, value);
    if (fd < 0 || write(fd, line, n) != n) abort();
    close(fd);
}

/* SPT_RDMA_FAULT=name:N makes the Nth call of that name fail, and every
 * later one. Separate several faults with commas. */
__attribute__((unused)) static int fault(const char *name, unsigned long call) {
    const char *spec = getenv("SPT_RDMA_FAULT");
    size_t n = strlen(name);
    for (; spec; spec = strchr(spec, ',')) {
        spec += *spec == ',';
        if (!strncmp(spec, name, n) && spec[n] == ':') return call >= strtoul(spec + n + 1, NULL, 10);
    }
    return 0;
}

/* A failed call reports missing access, or with the fault "unsupported" an
 * adapter that cannot do this at all. */
__attribute__((unused)) static void *refuse(void) {
    if (!fault("silent", 1)) errno = fault("unsupported", 1) ? EOPNOTSUPP : EPERM;
    return NULL;
}

#ifdef MLX5
_Bool mlx5dv_is_supported(void *device) { return device != NULL && !fault("mlx5", 1); }

void *mlx5dv_create_qp(void *context, void *queue, void *mlx) {
    /* A DC target on a shared receive queue and an explicit domain. */
    if (!context || FIELD(uint32_t, queue, 52) != 255 || !FIELD(void *, queue, 24) ||
        !FIELD(void *, queue, 64) || FIELD(uint32_t, mlx, 16) != 1) {
        errno = EINVAL;
        return NULL;
    }
    if (fault("qp", 1)) return refuse();
    note("qp", 1);
    return calloc(1, 256);
}
#endif

#ifdef VERBS
struct region {
    /* The public prefix of ibv_mr. The remote key is at offset 40. */
    void *context, *pd, *address;
    size_t length;
    uint32_t handle, lkey, rkey;
    struct region *next;
};

static struct { char name[64]; } device = {DEVICE};
static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
static struct region *live;
static uint32_t next_key = 0x1000;
static unsigned long registrations, deregistrations;
/* How many queues can take transfers. Steps at the same time have their own. */
static int ready;
static int listening = -1;

static int transfer(int fd, void *data, size_t n, int out) {
    while (n) {
        ssize_t done = out ? send(fd, data, n, MSG_NOSIGNAL) : recv(fd, data, n, 0);
        if (done <= 0) return -1;
        data = (char *)data + done;
        n -= done;
    }
    return 0;
}

struct request {
    uint64_t address;
    uint32_t length, key, write, reserved;
};

static void *serve(void *arg) {
    int fd = (int)(intptr_t)arg;
    struct request r;
    while (!transfer(fd, &r, sizeof r, 0)) {
        char *copy = malloc(r.length + 1);
        if (!copy || (r.write && transfer(fd, copy, r.length, 0))) {
            free(copy);
            break;
        }
        pthread_mutex_lock(&lock);
        struct region *m = live;
        while (m && m->rkey != r.key) m = m->next;
        uint64_t base = m ? (uint64_t)(uintptr_t)m->address : 0;
        int allowed = ready && m && r.address >= base && r.length <= m->length &&
                      r.address - base <= m->length - r.length;
        /* Deregistration needs this lock, as it waits for real transfers. */
        if (allowed && r.write) memcpy((void *)(uintptr_t)r.address, copy, r.length);
        if (allowed && !r.write) memcpy(copy, (void *)(uintptr_t)r.address, r.length);
        pthread_mutex_unlock(&lock);
        note(allowed ? "access" : "denied", r.length);
        uint8_t status = allowed;
        int failed = transfer(fd, &status, 1, 1) ||
                     (allowed && !r.write && transfer(fd, copy, r.length, 1));
        free(copy);
        if (failed) break;
    }
    close(fd);
    return NULL;
}

static void *acceptor(void *arg) {
    int fd;
    (void)arg;
    while ((fd = accept4(listening, NULL, NULL, SOCK_CLOEXEC)) >= 0) {
        pthread_t thread;
        if (pthread_create(&thread, NULL, serve, (void *)(intptr_t)fd)) abort();
        pthread_detach(thread);
    }
    return NULL;
}

/* The DC target number is this process's ID. It also names the socket. */
static void start(void) {
    struct sockaddr_un address = {.sun_family = AF_UNIX};
    pthread_t thread;
    if (listening >= 0) return;
    if (snprintf(address.sun_path, sizeof address.sun_path, "%s/%06x",
                 getenv("SPT_RDMA_FIXTURE"), (unsigned)getpid()) >= (int)sizeof address.sun_path)
        abort();
    listening = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (listening < 0 || bind(listening, (void *)&address, sizeof address) ||
        listen(listening, 128) || pthread_create(&thread, NULL, acceptor, NULL))
        abort();
    pthread_detach(thread);
}

void **ibv_get_device_list(int *count) {
    void **list = calloc(2, sizeof *list);
    list[0] = &device;
    if (count) *count = 1;
    return list;
}
void ibv_free_device_list(void **list) { free(list); }
const char *ibv_get_device_name(void *entry) { return entry; }

static void *object(const char *name) {
    if (fault(name, 1)) return refuse();
    note(name, 1);
    return calloc(1, 256);
}
static int release(const char *name, void *handle) {
    note(name, 1);
    free(handle);
    return 0;
}
void *ibv_open_device(void *entry) {
    if (entry != &device) return NULL;
    void *context = object("open");
    if (context) start();
    return context;
}
int ibv_close_device(void *context) { return release("close", context); }
void *ibv_alloc_pd(void *context) { return context ? object("pd") : NULL; }
int ibv_dealloc_pd(void *pd) {
    /* Busy while a registration still uses it, like the kernel. */
    pthread_mutex_lock(&lock);
    struct region *m = live;
    while (m && m->pd != pd) m = m->next;
    pthread_mutex_unlock(&lock);
    return m ? EBUSY : release("pd-free", pd);
}
void *ibv_create_cq(void *context, int entries, void *data, void *channel, int vector) {
    (void)data, (void)channel, (void)vector;
    return context && entries > 0 ? object("cq") : NULL;
}
void *ibv_create_srq(void *pd, void *init) {
    return pd && FIELD(uint32_t, init, 8) > 0 ? object("srq") : NULL;
}
int ibv_destroy_cq(void *cq) { return release("cq-free", cq); }
int ibv_destroy_srq(void *srq) { return release("srq-free", srq); }
int ibv_destroy_qp(void *qp) {
    pthread_mutex_lock(&lock);
    ready -= FIELD(uint32_t, qp, 128) == 2;
    pthread_mutex_unlock(&lock);
    return release("qp-free", qp);
}
int ibv_modify_qp(void *qp, void *attributes, int mask) {
    uint32_t state = FIELD(uint32_t, attributes, 0), *current = &FIELD(uint32_t, qp, 128);
    if ((state == 1 && *current == 0 && mask == 57 && FIELD(uint32_t, attributes, 32) == 7) ||
        (state == 2 && *current == 1 && mask == 33153)) {
        *current = state;
        if (state == 2) {
            FIELD(uint32_t, qp, 52) = getpid();
            pthread_mutex_lock(&lock);
            ready++;
            pthread_mutex_unlock(&lock);
        }
        return 0;
    }
    return EINVAL;
}
int ibv_query_port(void *context, uint8_t port, void *out) {
    if (!context || port != 1) return EINVAL;
    if (fault("query-port", 1)) return EPERM;
    /* The compatible symbol fills only the public prefix. */
    FIELD(uint32_t, out, 0) = fault("port", 1) ? 1 : 4;
    FIELD(uint32_t, out, 8) = 5;
    FIELD(uint16_t, out, 34) = 0;
    FIELD(uint8_t, out, 46) = 2;
    return 0;
}
int _ibv_query_gid_ex(void *context, uint32_t port, uint32_t index, void *out, uint32_t flags,
                      size_t size) {
    static const uint8_t gid[16] = {[10] = 0xff, 0xff, 127, 0, 0, 1};
    if (!context || port != 1 || index != 3 || flags || size != 32) return EINVAL;
    if (fault("query-gid", 1)) return ENOMEM;
    errno = EOPNOTSUPP; /* A success may leave any value behind. */
    memcpy(out, gid, sizeof gid);
    FIELD(uint32_t, out, 16) = index;
    FIELD(uint32_t, out, 20) = port;
    FIELD(uint32_t, out, 24) = 2;
    FIELD(uint32_t, out, 28) = 1; /* lo */
    return 0;
}
void *ibv_reg_mr(void *pd, void *address, size_t length, int access) {
    if (fault("slow-reg", 1)) {
        note("reg-started", length);
        usleep(500000);
    }
    pthread_mutex_lock(&lock);
    struct region *m = NULL;
    if (pd && length && access == 7 && !fault("reg", ++registrations)) {
        m = calloc(1, sizeof *m);
        m->pd = pd;
        m->address = address;
        m->length = length;
        /* A provider may issue the key of a deregistered region again. */
        m->rkey = fault("same-key", 1) ? next_key : next_key++;
        m->next = live;
        live = m;
    }
    pthread_mutex_unlock(&lock);
    if (m) note("reg", length);
    else errno = ENOMEM;
    return m;
}
int ibv_dereg_mr(void *mr) {
    if (fault("slow-dereg", 1)) usleep(3000000);
    pthread_mutex_lock(&lock);
    struct region **at = &live, *m;
    while (*at && *at != mr) at = &(*at)->next;
    m = *at;
    if (!m) abort();
    if (fault("dereg", ++deregistrations)) {
        pthread_mutex_unlock(&lock);
        note("dereg-failed", 1);
        return EIO;
    }
    *at = m->next;
    pthread_mutex_unlock(&lock);
    note("dereg", m->length);
    free(m);
    return 0;
}
#endif

#ifdef CM
/* Only its presence is checked. */
void *rdma_create_event_channel(void) { return NULL; }
#endif
