/* Preloaded by tests/rdma.py. The process sees one RDMA device on lo from a
 * directory of fixture files. All other paths are unchanged. SPT starts its
 * workers with a cleared environment, so child processes get ours again. */
#define _GNU_SOURCE
#include <dirent.h>
#include <dlfcn.h>
#include <fcntl.h>
#include <spawn.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#define NEXT(name) ((__typeof__(&name))dlsym(RTLD_NEXT, #name))

static const char *map(const char *path, char *buffer) {
    const char *root = getenv("SPT_RDMA_FIXTURE");
    if (!path || !root) return path;
    /* No fixture can be a device node. The null device has a known number. */
    if (!strcmp(path, "/dev/infiniband/uverbs0")) return "/dev/null";
    if (strncmp(path, "/sys/class/infiniband", 21) && strncmp(path, "/dev/infiniband", 15))
        return path;
    if (snprintf(buffer, PATH_MAX, "%s/root%s", root, path) >= PATH_MAX) abort();
    return buffer;
}

static int mode_of(int flags, va_list args) {
    return flags & (O_CREAT | __O_TMPFILE) ? va_arg(args, int) : 0;
}
int open(const char *path, int flags, ...) {
    char buffer[PATH_MAX];
    va_list args;
    va_start(args, flags);
    int mode = mode_of(flags, args);
    va_end(args);
    return NEXT(open)(map(path, buffer), flags, mode);
}
int open64(const char *path, int flags, ...) {
    char buffer[PATH_MAX];
    va_list args;
    va_start(args, flags);
    int mode = mode_of(flags, args);
    va_end(args);
    return NEXT(open64)(map(path, buffer), flags, mode);
}
DIR *opendir(const char *path) {
    char buffer[PATH_MAX];
    return NEXT(opendir)(map(path, buffer));
}
int statx(int dir, const char *path, int flags, unsigned mask, struct statx *out) {
    char buffer[PATH_MAX];
    return NEXT(statx)(dir, map(path, buffer), flags, mask, out);
}
int stat64(const char *path, struct stat64 *out) {
    char buffer[PATH_MAX];
    return NEXT(stat64)(map(path, buffer), out);
}
int lstat64(const char *path, struct stat64 *out) {
    char buffer[PATH_MAX];
    return NEXT(lstat64)(map(path, buffer), out);
}
ssize_t readlink(const char *path, char *out, size_t size) {
    char buffer[PATH_MAX];
    return NEXT(readlink)(map(path, buffer), out, size);
}
char *realpath(const char *path, char *out) {
    char buffer[PATH_MAX];
    return NEXT(realpath)(map(path, buffer), out);
}

static const char *const NAMES[] = {"LD_PRELOAD=", "LD_LIBRARY_PATH=", "SPT_RDMA_FIXTURE=",
                                    "SPT_RDMA_FAULT="};
enum { KEPT = sizeof NAMES / sizeof *NAMES };
static char *kept[KEPT];

__attribute__((constructor)) static void remember(void) {
    for (char **entry = environ; *entry; entry++)
        for (int i = 0; i < KEPT; i++)
            if (!strncmp(*entry, NAMES[i], strlen(NAMES[i]))) kept[i] = strdup(*entry);
}

static char **extend(char *const *env) {
    size_t n = 0;
    while (env && env[n]) n++;
    char **out = calloc(n + KEPT + 1, sizeof *out);
    size_t used = 0;
    for (int i = 0; i < KEPT; i++)
        if (kept[i]) out[used++] = kept[i];
    for (size_t i = 0; i < n; i++) {
        int ours = 0;
        for (int k = 0; k < KEPT; k++) ours |= !strncmp(env[i], NAMES[k], strlen(NAMES[k]));
        if (!ours) out[used++] = env[i];
    }
    return out;
}
int execvp(const char *file, char *const argv[]) {
    environ = extend(environ);
    return NEXT(execvp)(file, argv);
}
int posix_spawnp(pid_t *pid, const char *file, const posix_spawn_file_actions_t *actions,
                 const posix_spawnattr_t *attributes, char *const argv[], char *const env[]) {
    return NEXT(posix_spawnp)(pid, file, actions, attributes, argv, extend(env));
}
