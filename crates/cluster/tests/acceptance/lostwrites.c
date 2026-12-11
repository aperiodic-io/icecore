// A filesystem that loses unsynced writes, as an LD_PRELOAD shim (features/lostwrites.feature).
//
// A killed process loses nothing it wrote: the page cache outlives it. A machine that loses
// power loses every write its disk was not told to keep (fsync, fdatasync), and every
// directory entry whose directory was not synced. This shim makes a kill into that: writes go
// to the real files as always, and before each one the bytes it replaces go to a journal, with
// a mark at each sync. After the process is killed, `lostwrites.rs` reads the journal and puts
// back what was under every write no sync covered.
//
//   LD_PRELOAD=lostwrites.so ICECORE_LOST_WRITES=<journal> ICECORE_LOST_WRITES_DIR=<data dir>
//
// Journal records, each one write(2) to an O_APPEND file (`at` is the journal's length when
// the sync was called: it covers the records before it, not a write racing it):
//   W <ino> <offset> <n> <size before>\n<n bytes that were there>      a write or a truncate
//   S <ino> <at>\n          fsync or fdatasync of a file      D <path> <at>\n   fsync of a directory
//   C <ino> <path>\n        a file created                    U <path> <copy>\n a file removed
//   R <old> <new> <copy>\n  a rename (`copy`: a link to the file it replaced, or -)
//
// While the file `<journal>.full` exists the disk is full: a write that would grow a file, and
// a create, fail with ENOSPC (a write into space a file already has succeeds, as on ext4).
// While `<journal>.eio` exists, fsync and fdatasync fail with EIO: of every file while it is
// empty, else of the files whose path ends with what it holds ("streams.redb").
// While `<journal>.size` holds a number, the disk is that many bytes, of which the data
// directory's files take what they hold (their blocks): statvfs says so, and a write that would
// grow a file past it, and a create once it is full, fail with ENOSPC (features/writegate.feature).
//
// Limitation: what the node uses, no more. Not seen: writev/pwritev, mmap, O_DIRECT, io_uring,
// posix_fallocate, copy_file_range, the *at() calls with a directory fd, relative paths, mkdir and
// rmdir (a directory, once made, stays). A file's creation is kept by its own fsync as well as
// its directory's, as ext4 and XFS do in practice. Add a call here when the node starts using it:
// an unseen write counts as durable, which hides a bug and never invents one.
#define _GNU_SOURCE
#include <dirent.h>
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <unistd.h>

static int jfd = -1;
static const char *root, *journal;
static pthread_mutex_t mu = PTHREAD_MUTEX_INITIALIZER;

#define REAL(name) ((__typeof__(&name))dlsym(RTLD_NEXT, #name))

__attribute__((constructor)) static void init(void) {
  journal = getenv("ICECORE_LOST_WRITES");
  root = getenv("ICECORE_LOST_WRITES_DIR");
  if (journal && root)
    jfd = REAL(open)(journal, O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
}

static int under(const char *path) {
  size_t n = root ? strlen(root) : 0;
  return jfd >= 0 && path && strncmp(path, root, n) == 0 && (path[n] == '/' || path[n] == 0);
}

static int flag(const char *name) {
  char p[PATH_MAX];
  snprintf(p, sizeof p, "%s.%s", journal, name);
  return access(p, F_OK) == 0;
}

// The disk's size in bytes while `<journal>.size` says one, else -1.
static long long disk_size(void) {
  char p[PATH_MAX];
  snprintf(p, sizeof p, "%s.size", journal);
  int fd = REAL(open)(p, O_RDONLY | O_CLOEXEC);
  if (fd < 0)
    return -1;
  char b[32] = {0};
  ssize_t n = read(fd, b, sizeof b - 1);
  close(fd);
  return n > 0 ? atoll(b) : -1;
}

// The bytes the files under `dir` hold (`du`).
static long long du(const char *dir) {
  long long n = 0;
  DIR *d = opendir(dir);
  if (!d)
    return 0;
  struct dirent *e;
  while ((e = readdir(d))) {
    if (!strcmp(e->d_name, ".") || !strcmp(e->d_name, ".."))
      continue;
    char p[PATH_MAX];
    struct stat st;
    snprintf(p, sizeof p, "%s/%s", dir, e->d_name);
    if (lstat(p, &st) != 0)
      continue;
    n += (long long)st.st_blocks * 512;
    if (S_ISDIR(st.st_mode))
      n += du(p);
  }
  closedir(d);
  return n;
}

// Whether `grow` more bytes do not fit: the disk is full (`full`), or has a size they pass.
static int no_room(long long grow) {
  if (flag("full"))
    return 1;
  long long size = disk_size();
  return size >= 0 && du(root) + grow > size;
}

// The path of a file or directory of ours behind `fd`, and its stat.
static int ours(int fd, struct stat *st, char *path) {
  char link[64];
  if (jfd < 0 || fstat(fd, st) != 0 || !(S_ISREG(st->st_mode) || S_ISDIR(st->st_mode)))
    return 0;
  snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
  ssize_t n = readlink(link, path, PATH_MAX - 1);
  if (n < 0)
    return 0;
  path[n] = 0;
  return under(path);
}

static void line(const char *fmt, ...) {
  char b[3 * PATH_MAX];
  va_list ap;
  va_start(ap, fmt);
  int n = vsnprintf(b, sizeof b, fmt, ap);
  va_end(ap);
  if (REAL(write)(jfd, b, n) != n)
    abort();
}

// Before `len` bytes at `off` of a file `size` long change: what is there now.
static void before(const char *path, ino_t ino, off_t off, size_t len, off_t size) {
  char *b = malloc(96 + len);
  ssize_t n = 0;
  if (off < size) {
    int r = REAL(open)(path, O_RDONLY | O_CLOEXEC); // (the caller's fd may be write-only)
    n = pread(r, b + 96, len, off);
    close(r);
    if (n < 0)
      abort();
  }
  char h[96];
  int k = snprintf(h, sizeof h, "W %lu %ld %zd %ld\n", (unsigned long)ino, (long)off, n, (long)size);
  memcpy(b + 96 - k, h, k);
  if (REAL(write)(jfd, b + 96 - k, k + n) != k + n)
    abort();
  free(b);
}

// 0 to go on with the write, -1 if the disk is full.
static int writing(int fd, off_t off, size_t len) {
  struct stat st;
  char path[PATH_MAX];
  if (!ours(fd, &st, path) || !S_ISREG(st.st_mode))
    return 0;
  if (off < 0)
    off = (fcntl(fd, F_GETFL) & O_APPEND) ? st.st_size : lseek(fd, 0, SEEK_CUR);
  if (off + (off_t)len > st.st_size && no_room(off + (off_t)len - st.st_size)) {
    errno = ENOSPC;
    return -1;
  }
  before(path, st.st_ino, off, len, st.st_size);
  return 0;
}

ssize_t pwrite64(int fd, const void *buf, size_t len, off_t off) {
  pthread_mutex_lock(&mu);
  ssize_t r = writing(fd, off, len) ? -1 : REAL(pwrite64)(fd, buf, len, off);
  pthread_mutex_unlock(&mu);
  return r;
}
ssize_t pwrite(int fd, const void *buf, size_t len, off_t off) {
  return pwrite64(fd, buf, len, off);
}

ssize_t write(int fd, const void *buf, size_t len) {
  pthread_mutex_lock(&mu);
  ssize_t r = writing(fd, -1, len) ? -1 : REAL(write)(fd, buf, len);
  pthread_mutex_unlock(&mu);
  return r;
}

int ftruncate64(int fd, off_t len) {
  struct stat st;
  char path[PATH_MAX];
  pthread_mutex_lock(&mu);
  int r = -1;
  if (ours(fd, &st, path) && S_ISREG(st.st_mode)) {
    if (len > st.st_size && no_room(len - st.st_size)) {
      errno = ENOSPC;
      goto out;
    }
    before(path, st.st_ino, len, len < st.st_size ? st.st_size - len : 0, st.st_size);
  }
  r = REAL(ftruncate64)(fd, len);
out:
  pthread_mutex_unlock(&mu);
  return r;
}
int ftruncate(int fd, off_t len) { return ftruncate64(fd, len); }

// A spare segment's space reserved (`icecore-storage`'s `Spares::reserve`): it grows the file as
// ftruncate does, and needs room, so it fails while the disk is full.
int fallocate64(int fd, int mode, off_t off, off_t len) {
  struct stat st;
  char path[PATH_MAX];
  pthread_mutex_lock(&mu);
  int r = -1;
  if (ours(fd, &st, path) && S_ISREG(st.st_mode)) {
    if (no_room(off + len - (long long)st.st_blocks * 512)) {
      errno = ENOSPC;
      goto out;
    }
    if (off + len > st.st_size)
      before(path, st.st_ino, off + len, 0, st.st_size);
  }
  r = REAL(fallocate64)(fd, mode, off, len);
out:
  pthread_mutex_unlock(&mu);
  return r;
}
int fallocate(int fd, int mode, off_t off, off_t len) { return fallocate64(fd, mode, off, len); }

// Whether an fsync of `path` fails now (`<journal>.eio`).
static int eio(const char *path) {
  char p[PATH_MAX], want[PATH_MAX];
  snprintf(p, sizeof p, "%s.eio", journal);
  int fd = REAL(open)(p, O_RDONLY | O_CLOEXEC);
  if (fd < 0)
    return 0;
  ssize_t n = read(fd, want, sizeof want - 1);
  close(fd);
  if (n <= 0)
    return 1;
  want[n] = 0;
  size_t l = strlen(path);
  return l >= (size_t)n && strcmp(path + l - n, want) == 0;
}

static int synced(int fd, int (*real)(int)) {
  struct stat st;
  char path[PATH_MAX];
  if (!ours(fd, &st, path))
    return real(fd);
  if (eio(path)) {
    errno = EIO;
    return -1;
  }
  pthread_mutex_lock(&mu);
  long at = lseek(jfd, 0, SEEK_END);
  pthread_mutex_unlock(&mu);
  // a disk's flush takes time: 2 ms, so that a cut under load lands between writes and their
  // sync (a virtual disk whose cache answers at once leaves almost no such moment)
  usleep(2000);
  int r = real(fd);
  if (r == 0 && S_ISDIR(st.st_mode))
    line("D %s %ld\n", path, at);
  else if (r == 0)
    line("S %lu %ld\n", (unsigned long)st.st_ino, at);
  return r;
}
int fsync(int fd) { return synced(fd, REAL(fsync)); }
int fdatasync(int fd) { return synced(fd, REAL(fdatasync)); }

static int opening(const char *path, int flags, mode_t mode, int (*real)(const char *, int, ...)) {
  struct stat st;
  if (!under(path) || !(flags & (O_CREAT | O_TRUNC)))
    return real(path, flags, mode);
  pthread_mutex_lock(&mu);
  int fd = -1, was = stat(path, &st) == 0;
  if (!was && no_room(1)) {
    errno = ENOSPC;
    goto out;
  }
  if (was && (flags & O_TRUNC) && S_ISREG(st.st_mode) && st.st_size > 0)
    before(path, st.st_ino, 0, st.st_size, st.st_size);
  fd = real(path, flags, mode);
  if (fd >= 0 && !was && fstat(fd, &st) == 0)
    line("C %lu %s\n", (unsigned long)st.st_ino, path);
out:
  pthread_mutex_unlock(&mu);
  return fd;
}
int open64(const char *path, int flags, ...) {
  va_list ap;
  va_start(ap, flags);
  mode_t mode = va_arg(ap, mode_t);
  va_end(ap);
  return opening(path, flags, mode, REAL(open64));
}
int open(const char *path, int flags, ...) {
  va_list ap;
  va_start(ap, flags);
  mode_t mode = va_arg(ap, mode_t);
  va_end(ap);
  return opening(path, flags, mode, REAL(open));
}

// A link to the file at `path` that a rename or an unlink is about to take away.
static void copy(const char *path, char *to) {
  static int n;
  struct stat st;
  strcpy(to, "-");
  if (stat(path, &st) != 0)
    return;
  snprintf(to, PATH_MAX, "%s.copy.%d.%d", journal, getpid(), n++);
  if (link(path, to) != 0)
    abort();
}

int rename(const char *old, const char *new) {
  if (!under(new))
    return REAL(rename)(old, new);
  char to[PATH_MAX];
  pthread_mutex_lock(&mu);
  copy(new, to);
  int r = REAL(rename)(old, new);
  if (r == 0)
    line("R %s %s %s\n", old, new, to);
  pthread_mutex_unlock(&mu);
  return r;
}

int unlink(const char *path) {
  if (!under(path))
    return REAL(unlink)(path);
  char to[PATH_MAX];
  pthread_mutex_lock(&mu);
  copy(path, to);
  int r = REAL(unlink)(path);
  if (r == 0)
    line("U %s %s\n", path, to);
  pthread_mutex_unlock(&mu);
  return r;
}

// The volume's size and free bytes, while the disk has a size; none at all while `<journal>.nosize`
// is there (a filesystem with no statfs, as LazyFS 0.3.0: 0 blocks, writes taken all the same).
static void sized(const char *path, struct statvfs *v) {
  if (flag("nosize") && under(path)) {
    v->f_blocks = v->f_bfree = v->f_bavail = 0;
    return;
  }
  long long size = disk_size();
  if (size < 0 || !under(path))
    return;
  long long used = du(root), unit = v->f_frsize ? v->f_frsize : 4096;
  v->f_blocks = size / unit;
  v->f_bfree = v->f_bavail = (size > used ? size - used : 0) / unit;
}
int statvfs(const char *path, struct statvfs *v) {
  int r = REAL(statvfs)(path, v);
  if (r == 0)
    sized(path, v);
  return r;
}
int statvfs64(const char *path, struct statvfs64 *v) {
  int r = REAL(statvfs64)(path, v);
  if (r == 0)
    sized(path, (struct statvfs *)v);
  return r;
}
