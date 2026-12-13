// service.cpp — single C++ HTTP service, two modes:
//   post : GET /get?id=N  -> Redis (sharded by id%n) -> miss -> MongoDB (sharded) -> fill Redis (TTL 60s)
//   echo : GET /echo?id=N -> returns id (for the nginx-distribution experiment)
// Minimal HTTP/1.1 server with keep-alive, thread pool, hiredis (thread-local ctx),
// mongoc (thread-safe client). No external HTTP lib -> trivial build.
#include <sys/socket.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <pthread.h>
#include <signal.h>
#include <errno.h>
#include <string.h>
#include <stdio.h>
#include <stdlib.h>
#include <string>
#include <vector>
#include <sstream>
#include <atomic>
#include <chrono>
#include <hiredis/hiredis.h>
#include <mongoc/mongoc.h>
#include <bson/bson.h>

static std::vector<std::string> split(const std::string &s, char d) {
    std::vector<std::string> out; std::stringstream ss(s); std::string it;
    while (std::getline(ss, it, d)) if (!it.empty()) out.push_back(it);
    return out;
}

static std::string g_mode = "echo";
static int g_port = 8080;
static int g_threads = 16;
static int g_ttl = 60;
static int g_listen_fd = -1;
static std::vector<std::string> g_redis_hosts;
static std::vector<std::string> g_mongo_hosts;

// ---- mongoc pool (thread-safe clients, shared) ----
struct MongoPool {
    std::vector<mongoc_client_t*> clients;
    std::vector<mongoc_collection_t*> colls;
    int n = 0;
    void init(const std::string &hostlist) {
        auto hosts = split(hostlist, ',');
        n = hosts.size();
        for (auto &h : hosts) {
            char uri[256];
            snprintf(uri, sizeof(uri), "mongodb://%s:27017", h.c_str());
            mongoc_uri_t *u = mongoc_uri_new(uri);
            if (!u) { fprintf(stderr, "bad mongo uri %s\n", uri); continue; }
            mongoc_client_t *c = mongoc_client_new_from_uri(u);
            mongoc_client_set_appname(c, "postsvc");
            mongoc_database_t *db = mongoc_client_get_database(c, "social");
            mongoc_collection_t *col = mongoc_database_get_collection(db, "posts");
            // ping to fail fast
            bson_t ping = BSON_INITIALIZER; BSON_APPEND_INT32(&ping, "ping", 1);
            bson_error_t err;
            if (!mongoc_client_command_simple(c, "admin", &ping, nullptr, nullptr, &err))
                fprintf(stderr, "mongo %s ping failed: %s\n", h.c_str(), err.message);
            bson_destroy(&ping);
            clients.push_back(c); colls.push_back(col);
            mongoc_uri_destroy(u);
        }
    }
    bool find(int shard, long id, std::string &val) {
        if (shard < 0 || shard >= n) return false;
        bson_t *q = bson_new();
        BSON_APPEND_INT64(q, "id", (int64_t)id);
        mongoc_cursor_t *cur = mongoc_collection_find_with_opts(colls[shard], q, nullptr, nullptr);
        const bson_t *doc; bool found = false;
        if (mongoc_cursor_next(cur, &doc)) {
            bson_iter_t it;
            if (bson_iter_init_find(&it, doc, "body")) {
                uint32_t len = 0; const char *s = bson_iter_utf8(&it, &len);
                val.assign(s, len); found = true;
            }
        }
        mongoc_cursor_destroy(cur);
        bson_destroy(q);
        return found;
    }
};
static MongoPool g_mongo;

// ---- thread-local redis contexts (hiredis ctx is NOT thread-safe) ----
static pthread_key_t g_tls_key;
static pthread_once_t g_tls_once = PTHREAD_ONCE_INIT;
struct TlsRedis { std::vector<redisContext*> ctx; };
static void tls_dtor(void *p) {
    auto t = (TlsRedis*)p;
    if (!t) return;
    for (auto c : t->ctx) if (c) redisFree(c);
    delete t;
}
static void tls_init() { pthread_key_create(&g_tls_key, tls_dtor); }
static TlsRedis* tls_redis() {
    pthread_once(&g_tls_once, tls_init);
    auto t = (TlsRedis*)pthread_getspecific(g_tls_key);
    if (!t) {
        t = new TlsRedis();
        for (auto &h : g_redis_hosts) {
            struct timeval tv = {0, 200000};
            redisContext *c = redisConnectWithTimeout(h.c_str(), 6379, tv);
            if (!c || c->err) {
                fprintf(stderr, "redis %s connect failed: %s\n", h.c_str(), c ? c->errstr : "alloc");
                t->ctx.push_back(nullptr);
            } else t->ctx.push_back(c);
        }
        pthread_setspecific(g_tls_key, t);
    }
    return t;
}

// ---- HTTP helpers ----
static void send_resp(int fd, int status, const std::string &body,
                      const std::string &cache_hdr, bool keepalive) {
    const char *reason = status==200 ? "OK" : status==404 ? "Not Found" : "Bad Request";
    char hdr[512];
    int hl = snprintf(hdr, sizeof(hdr),
        "HTTP/1.1 %d %s\r\nContent-Type: text/plain\r\nContent-Length: %zu\r\n"
        "Connection: %s\r\n%sServer: postsvc\r\n\r\n",
        status, reason, body.size(), keepalive ? "keep-alive" : "close", cache_hdr.c_str());
    if (hl > 0) {
        ssize_t w = write(fd, hdr, hl);
        (void)w;
        if (!body.empty()) { ssize_t w2 = write(fd, body.data(), body.size()); (void)w2; }
    }
}

static long parse_id(const char *path) {
    const char *q = strchr(path, '?');
    if (!q) return 0;
    const char *p = strstr(q, "id=");
    if (!p) return 0;
    return atol(p + 3);
}

static void handle_conn(int fd) {
    struct timeval tv; tv.tv_sec = 2; tv.tv_usec = 0;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    int one = 1; setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    char buf[8192];
    for (;;) {
        ssize_t total = 0;
        bool got = false;
        while (total < (ssize_t)sizeof(buf) - 1) {
            ssize_t r = read(fd, buf + total, sizeof(buf) - 1 - total);
            if (r <= 0) return;
            total += (int)r; buf[total] = 0;
            if (strstr(buf, "\r\n\r\n")) { got = true; break; }
        }
        if (!got) return;
        char method[16] = {0}, path[2048] = {0};
        sscanf(buf, "%15s %2047s", method, path);
        // keep-alive: default on for HTTP/1.1 unless Connection: close
        bool keepalive = strstr(path, "HTTP/1.1");
        if (strcasestr(buf, "Connection: close")) keepalive = false;
        std::string body; int status = 200; std::string cache_hdr;
        if (strncmp(path, "/get", 4) == 0) {
            long id = parse_id(path);
            if (id <= 0 || g_mode != "post") { status = 400; body = "bad id"; }
            else {
                int rshard = id % g_redis_hosts.size();
                int mshard = id % g_mongo.n;
                std::string key = "post:" + std::to_string(id);
                auto tls = tls_redis();
                redisContext *rc = tls->ctx[rshard];
                bool hit = false;
                if (rc) {
                    redisReply *rp = (redisReply*)redisCommand(rc, "GET %s", key.c_str());
                    if (rp) {
                        if (rp->type == REDIS_REPLY_STRING) { body.assign(rp->str, rp->len); hit = true; }
                        freeReplyObject(rp);
                    } else {
                        // broken ctx — drop it so the next request reconnects
                        redisFree(rc); rc = nullptr; tls->ctx[rshard] = nullptr;
                    }
                }
                if (!hit) {
                    cache_hdr = "X-Cache: MISS\r\n";
                    if (g_mongo.find(mshard, id, body)) {
                        status = 200;
                        if (rc) {
                            redisReply *sp = (redisReply*)redisCommand(rc, "SETEX %s %d %b",
                                key.c_str(), g_ttl, body.c_str(), (size_t)body.size());
                            if (sp) freeReplyObject(sp);
                        }
                    } else { status = 404; body = "notfound"; }
                } else {
                    cache_hdr = "X-Cache: HIT\r\n";
                }
            }
        } else if (strncmp(path, "/echo", 5) == 0) {
            long id = parse_id(path);
            body = std::to_string(id > 0 ? id : 0);
        } else if (strncmp(path, "/health", 7) == 0) {
            body = "ok";
        } else { status = 404; body = "nf"; }
        send_resp(fd, status, body, cache_hdr, keepalive);
        if (!keepalive) return;
    }
}

static void* worker(void*) {
    for (;;) {
        int cfd = accept(g_listen_fd, nullptr, nullptr);
        if (cfd < 0) { if (errno == EINTR) continue; continue; }
        handle_conn(cfd);
        close(cfd);
    }
    return nullptr;
}

int main(int argc, char **argv) {
    signal(SIGPIPE, SIG_IGN);
    if (argc > 1) g_mode = argv[1];
    const char *m = getenv("MODE"); if (m) g_mode = m;
    const char *p = getenv("PORT"); if (p) g_port = atoi(p);
    const char *t = getenv("THREADS"); if (t) g_threads = atoi(t);
    const char *ttl = getenv("REDIS_TTL"); if (ttl) g_ttl = atoi(ttl);
    mongoc_init();

    if (g_mode == "post") {
        const char *rh = getenv("REDIS_HOSTS");
        const char *mh = getenv("MONGO_HOSTS");
        if (!rh || !mh) { fprintf(stderr, "REDIS_HOSTS and MONGO_HOSTS required for post mode\n"); return 1; }
        g_redis_hosts = split(rh, ',');
        g_mongo.init(mh);
        fprintf(stderr, "post mode: %zu redis, %d mongo, ttl=%d\n", g_redis_hosts.size(), g_mongo.n, g_ttl);
    } else {
        fprintf(stderr, "echo mode: port=%d threads=%d\n", g_port, g_threads);
    }

    g_listen_fd = socket(AF_INET, SOCK_STREAM, 0);
    int one = 1;
    setsockopt(g_listen_fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    struct sockaddr_in addr; memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET; addr.sin_addr.s_addr = INADDR_ANY; addr.sin_port = htons(g_port);
    if (bind(g_listen_fd, (struct sockaddr*)&addr, sizeof(addr)) < 0) { perror("bind"); return 1; }
    listen(g_listen_fd, 1024);

    std::vector<pthread_t> threads(g_threads);
    for (int i = 0; i < g_threads; i++) pthread_create(&threads[i], nullptr, worker, nullptr);
    fprintf(stderr, "listening on :%d (%d threads)\n", g_port, g_threads);
    for (auto &th : threads) pthread_join(th, nullptr);
    mongoc_cleanup();
    return 0;
}
