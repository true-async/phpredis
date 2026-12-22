/*
  TrueAsync connection pool for phpredis.
  See TRUE_ASYNC_POOL.md for the design and algorithm.

  The user-facing Redis object becomes a template: its own RedisSock is never
  opened. Physical connections live in a zend_async_pool_t. Two paths share
  them:
    - checkout: a coroutine borrows a private connection for a command burst or
      a pinned stateful sequence (MULTI/WATCH/SUBSCRIBE/SELECT) and returns it;
    - multiplex: stateless commands ride shared lanes (one socket, many
      coroutines) via an in-order reply pump. See the redis_mux_* section.
*/

#include "php_redis.h"

#ifdef HAVE_CONFIG_H
#include "config.h"
#endif

#include "common.h"
#include "library.h"
#include "redis_pool.h"
#include "Zend/zend_async_API.h"
#include "Zend/zend_hrtime.h"
#include "zend_exceptions.h"
#include "php_streams.h"
#include "php_network.h"
#ifdef HAVE_SYS_SOCKET_H
#include <sys/socket.h>
#endif

extern zend_class_entry *redis_exception_ce;

/* Lanes write with send(): a peer that closed must not raise SIGPIPE in SAPIs
 * that do not ignore it. Platforms without the flag do not raise it there. */
#ifndef MSG_NOSIGNAL
# define MSG_NOSIGNAL 0
#endif
#ifndef MSG_PEEK
# define MSG_PEEK 0x2
#endif

/* A lane whose reconnect failed is not tried again before this, so a Redis that
 * is down costs one connect attempt per lane per interval, not one per command. */
#define REDIS_MUX_RETRY_INTERVAL_NS ((zend_hrtime_t)1000 * 1000 * 1000)

/*
 * Long-lived association between a pool and a coroutine. Created once on first
 * acquire, reused for subsequent acquire/release cycles within the same
 * coroutine, freed when the coroutine finalizes.
 */
typedef struct {
	zend_async_event_callback_t event;  /* must be first for the callback cast */
	redis_async_pool *pool;             /* owning pool, NULL once destroyed */
	RedisSock   *conn;                  /* checked-out conn, NULL if released */
	zend_ulong   coro_key;             /* key in pool->bindings */
	bool         has_coro_callback;    /* registered with the coroutine event */
	bool         db_pending;           /* a dead conn was on wanted_db; the next conn must SELECT it */
	long         wanted_db;            /* meaningful only while db_pending */
} redis_pool_binding_t;

/*
 * One in-flight multiplexed command: a Future the sending coroutine awaits,
 * resolved by the reply pump with the framed reply. Linked in the lane's FIFO
 * so reply order (the Redis wire guarantee) maps to waiter order.
 */
typedef struct _redis_mux_waiter {
	zend_future_t            *future;   /* awaitable (holds a ref); resolved with the framed reply */
	struct _redis_mux_waiter *next;
	bool                      abandoned;/* sender gone (cancelled): pump discards the reply */
	bool                      detached; /* left the FIFO with its future completed: from
	                                       here on the sender alone owns the node and the
	                                       future's ref, whatever woke it */
	bool                      lane_failed;/* detached because the lane dropped: sender throws */
	zend_hrtime_t             sent_at;  /* when the command left out_buf (queued, until then), ns */
	bool                      timed_out; /* no reply within read_timeout: sender dropped the lane */
} redis_mux_waiter_t;

/*
 * A picker waiting for a lane that is being reconnected. Each waiter has its
 * own trigger event; a reconnect attempt wakes every waiter so it can re-scan
 * the lane array instead of failing because all lanes are momentarily
 * connecting.
 */
typedef struct _redis_mux_wait {
	zend_async_trigger_event_t *trigger;
	struct _redis_mux_wait     *next;
	bool                        queued;
} redis_mux_wait_t;

/*
 * One multiplex lane: a shared physical connection carrying many coroutines'
 * stateless commands with an in-order pending-reply FIFO. Opened eagerly at pool
 * construction. A lane whose connection dropped is dead until a command picks it
 * again and reconnects it; its RedisSock stays allocated, without a stream, for
 * senders that still have to parse a reply delivered before the drop.
 */
typedef struct _redis_mux {
	redis_async_pool *pool;             /* owning pool (lane context for the pump) */
	RedisSock        *sock;             /* shared physical connection; never NULL */
	bool              dead;             /* connection dropped; reconnected on pick */
	bool              connecting;       /* a picker is parked reconnecting it; others skip it */
	zend_hrtime_t     retry_at;         /* earliest reconnect attempt after a failed one, ns */
	zend_hrtime_t     last_recv;        /* when bytes last arrived, ns; read_timeout runs from it */
	php_socket_t      fd;               /* cached socket fd (non-blocking send/recv) */
	redis_mux_waiter_t *head, *tail;    /* in-flight FIFO; order == reply order */
	redis_mux_waiter_t *unsent;         /* first waiter whose command is still in out_buf */
	uint32_t          in_flight;        /* pending replies; drives lane selection */
	zend_async_poll_event_t *poll_ev;   /* one combined watch: READABLE while in-flight,
	                                       WRITABLE while out_buf has unsent bytes. A single
	                                       handle per fd (two would conflict in libuv). */
	async_poll_event  armed;            /* mask currently armed on poll_ev */
	smart_string      out_buf;          /* pending outbound bytes (batched) */
	smart_string      in_buf;           /* inbound bytes awaiting framing */
} redis_mux_t;

struct _redis_async_pool {
	zend_async_pool_t *async_pool;      /* physical RedisSock resources */
	HashTable         *bindings;        /* coro_key -> redis_pool_binding_t* */
	HashTable         *opts;            /* dup'd ctor options; factory re-applies */
	zend_object       *wrapper;         /* cached getPool() wrapper, released on destroy */
	long               db_default;      /* configured DB; drift pins the conn */
	redis_mux_t      **lanes;           /* mux lanes (opened at construction) */
	uint32_t           lane_count;      /* number of lanes (== configured mux) */
	redis_mux_wait_t  *wait_head;       /* pickers parked while every lane is reconnecting */
	redis_mux_wait_t  *wait_tail;
	RedisSock         *template_sock;   /* the object's own socket: source of setOption() state */
	uint32_t           opt_gen;         /* bumped by setOption(); conns re-sync lazily */
};

bool redis_sock_is_async(const RedisSock *sock)
{
	const zend_coroutine_t *coro = ZEND_ASYNC_CURRENT_COROUTINE;

	return sock->pooled || (coro != NULL && !ZEND_COROUTINE_IS_MAIN(coro));
}

/* True if the exception ends the coroutine's work or wraps one that does: a
 * cancellation, exit(), or whatever object the coroutine was cancelled with (an
 * HTTP server cancels a handler whose client left with its own exception). */
static bool redis_pool_exception_is_cancellation(zend_object *ex)
{
	const zend_coroutine_t *coro = ZEND_ASYNC_CURRENT_COROUTINE;
	const bool cancelled = coro != NULL && ZEND_COROUTINE_IS_CANCELLED(coro);

	while (ex != NULL) {
		if (zend_is_unwind_exit(ex) || zend_is_graceful_exit(ex)
			|| instanceof_function(ex->ce, zend_ce_cancellation)
			|| (cancelled && !instanceof_function(ex->ce, redis_exception_ce))) {
			return true;
		}

		zval rv;
		zval *previous = zend_read_property_ex(zend_get_exception_base(ex), ex,
			ZSTR_KNOWN(ZEND_STR_PREVIOUS), 1, &rv);
		ex = Z_TYPE_P(previous) == IS_OBJECT ? Z_OBJ_P(previous) : NULL;
	}

	return false;
}

bool redis_async_is_cancelled(void)
{
	return UNEXPECTED(EG(exception) != NULL) && ZEND_ASYNC_CURRENT_COROUTINE != NULL
		&& redis_pool_exception_is_cancellation(EG(exception));
}

bool redis_async_sleep(zend_ulong usec)
{
	zend_coroutine_t *coro = ZEND_ASYNC_CURRENT_COROUTINE;

	/* A coroutine that is unwinding, or has an exception pending, must not park. */
	if (coro == NULL || ZEND_ASYNC_IS_SCHEDULER_CONTEXT || EG(exception) != NULL
		|| ZEND_COROUTINE_IS_BAILOUT(coro) || ZEND_COROUTINE_IS_FINISHED(coro)) {
		return false;
	}

	zend_async_waker_new_with_timeout(coro, (usec + 999) / 1000, NULL);
	if (EXPECTED(EG(exception) == NULL)) {
		ZEND_ASYNC_SUSPEND();
	}
	zend_async_waker_clean(coro);

	return true;
}

/* Copy the setOption() state (serializer, compression, prefix, ...) from the
 * template socket onto a pooled connection. */
static void redis_pool_copy_opts(const RedisSock *tpl, RedisSock *dst)
{
	if (UNEXPECTED(tpl == NULL || tpl == dst)) {
		return;
	}

	dst->serializer = tpl->serializer;
	dst->pack_ignore_numbers = tpl->pack_ignore_numbers;
	dst->compression = tpl->compression;
	dst->compression_level = tpl->compression_level;
	dst->reply_literal = tpl->reply_literal;
	dst->null_mbulk_as_null = tpl->null_mbulk_as_null;
	dst->scan = tpl->scan;
	dst->max_retries = tpl->max_retries;

	/* Retry policy, not the per-connection retry state (previous_backoff). */
	dst->backoff.algorithm = tpl->backoff.algorithm;
	dst->backoff.base = tpl->backoff.base;
	dst->backoff.cap = tpl->backoff.cap;

	if (dst->prefix != NULL) {
		zend_string_release(dst->prefix);
		dst->prefix = NULL;
	}

	if (tpl->prefix != NULL) {
		dst->prefix = zend_string_copy(tpl->prefix);
	}

	dst->read_timeout = tpl->read_timeout;
	dst->tcp_keepalive = tpl->tcp_keepalive;
}

/* Push the stream-level options onto an open socket. A fresh connection gets
 * them from redis_sock_connect() instead. */
static void redis_pool_apply_live_opts(RedisSock *sock)
{
	if (sock->stream == NULL) {
		return;
	}

	struct timeval read_tv;
	read_tv.tv_sec = (time_t)sock->read_timeout;
	read_tv.tv_usec = (int)((sock->read_timeout - read_tv.tv_sec) * 1000000);

	/* 0 means no timeout: never arm a zero deadline. */
	if (read_tv.tv_sec != 0 || read_tv.tv_usec != 0) {
		php_stream_set_option(sock->stream, PHP_STREAM_OPTION_READ_TIMEOUT, 0, &read_tv);
	}

	int keepalive = sock->tcp_keepalive ? 1 : 0;
	php_netstream_data_t *net = (php_netstream_data_t *)sock->stream->abstract;
	setsockopt(net->socket, SOL_SOCKET, SO_KEEPALIVE, (char *)&keepalive, sizeof(keepalive));
}

/* Bring a pooled connection up to the template's current option generation. */
static zend_always_inline void redis_pool_sync_opts(const redis_async_pool *rp, RedisSock *sock)
{
	if (EXPECTED(sock == NULL || sock->opt_gen == rp->opt_gen)) {
		return;
	}

	redis_pool_copy_opts(rp->template_sock, sock);
	redis_pool_apply_live_opts(sock);
	sock->opt_gen = rp->opt_gen;
}

/* Stable hash key for the current coroutine (zend_object handle when available,
 * pointer otherwise). Mirrors the PDO pool key derivation. */
static zend_always_inline zend_ulong redis_pool_coro_key(zend_coroutine_t *coro)
{
	if (ZEND_ASYNC_EVENT_IS_ZEND_OBJ(&coro->event)) {
		return (zend_ulong)ZEND_ASYNC_EVENT_TO_OBJECT(&coro->event)->handle;
	}

	return ((uintptr_t)coro) >> ZEND_MM_ALIGNMENT_LOG2;
}

/* Binding for the current coroutine, or NULL if none (or no pool bindings). */
static redis_pool_binding_t *redis_pool_current_binding(const redis_async_pool *rp)
{
	if (rp->bindings == NULL) {
		return NULL;
	}

	zend_coroutine_t *coro = ZEND_ASYNC_CURRENT_COROUTINE;
	return zend_hash_index_find_ptr(rp->bindings, coro ? redis_pool_coro_key(coro) : 0);
}

/* True if the connection currently carries pub/sub subscriptions. */
static bool redis_pool_sock_subscribed(const RedisSock *sock)
{
	for (int i = 0; i < REDIS_SUBS_BUCKETS; i++) {
		if (sock->subs[i] != NULL) {
			return true;
		}
	}

	return false;
}

/* A connection must stay pinned to its coroutine while stateful: mid
 * MULTI/PIPELINE, WATCH active, subscribed, or moved off the default DB.
 * A subscribe loop pins it even after an unsubscribe() from its callback
 * cleared subs[]: the loop reads the RedisSock again once the callback returns. */
static bool redis_conn_is_pinned(const redis_async_pool *rp, const RedisSock *sock)
{
	return !IS_ATOMIC(sock)
		|| sock->watching
		|| sock->subscribe_depth > 0
		|| redis_pool_sock_subscribed(sock)
		|| sock->dbNumber != rp->db_default;
}

/* True when a command may ride the shared multiplexed socket. Commands that open
 * a stateful sequence, block, or rebind the connection are excluded and must take
 * a private checkout connection instead. The name is the command verb known at
 * dispatch (the kw, or the method token) — no need to re-parse it from the wire
 * bytes; the comparison is case-insensitive (kw is upper, tokens are lower).
 * The built command is looked at only for the verbs an argument makes blocking. */
bool redis_cmd_is_multiplexable(const char *name, const char *cmd, size_t cmd_len)
{
	static const char *const blocklist[] = {
		"MULTI", "EXEC", "DISCARD", "WATCH", "UNWATCH",
		"SUBSCRIBE", "UNSUBSCRIBE", "PSUBSCRIBE", "PUNSUBSCRIBE",
		"SSUBSCRIBE", "SUNSUBSCRIBE",
		"BLPOP", "BRPOP", "BLMOVE", "BRPOPLPUSH", "BLMPOP",
		"BZPOPMIN", "BZPOPMAX", "BZMPOP",
		"WAIT", "WAITAOF", "SELECT", "SWAPDB", "MONITOR", "RESET",
		NULL
	};

	if (name == NULL) {
		return false;
	}

	for (size_t i = 0; blocklist[i] != NULL; i++) {
		if (strcasecmp(name, blocklist[i]) == 0) {
			return false;
		}
	}

	if (strcasecmp(name, "XREAD") == 0 || strcasecmp(name, "XREADGROUP") == 0) {
		/* A key or group of that name matches too; it only costs a checkout. */
		return php_memnstr(cmd, ZEND_STRL("$5\r\nBLOCK\r\n"), cmd + cmd_len) == NULL;
	}

	return true;
}

/*
 * RESP frame-boundary scanner (non-blocking, partial-frame safe).
 *
 * Used by the multiplex reply pump to detect a complete reply in a buffer
 * without materializing it: the pump only needs the byte boundary, the resumed
 * coroutine then runs phpredis's normal parser over the framed bytes.
 */

/* Offset just past the first \r\n at or after `from`, or 0 if no complete line. */
static size_t resp_line_end(const char *buf, size_t len, size_t from)
{
	for (size_t i = from; i + 1 < len; i++) {
		if (buf[i] == '\r' && buf[i + 1] == '\n') {
			return i + 2;
		}
	}

	return 0;
}

/* Parse the (possibly negative) integer header between `from` and \r\n. On
 * success sets *out and returns the offset past \r\n; 0 if the line is partial. */
static size_t resp_int_line(const char *buf, size_t len, size_t from, long *out)
{
	size_t end = resp_line_end(buf, len, from);
	if (end == 0) {
		return 0;
	}

	long sign = 1, n = 0;
	size_t i = from;

	if (buf[i] == '-') {
		sign = -1;
		i++;
	} else if (buf[i] == '+') {
		i++;
	}

	for (; i + 2 <= end; i++) {
		const char c = buf[i];
		if (c < '0' || c > '9') {
			break;
		}
		n = n * 10 + (c - '0');
	}

	*out = sign * n;
	return end;
}

/* Length of one complete RESP value at buf[0..len), or 0 if more bytes are
 * needed. Handles RESP2 and RESP3 (maps/sets/push/attributes); an attribute is
 * transparent — it is consumed together with the reply it prefixes. */
static size_t resp_scan(const char *buf, size_t len)
{
	if (len < 1) {
		return 0;
	}

	switch (buf[0]) {
		case '+': case '-': case ':': case '_': case ',': case '#': case '(':
			return resp_line_end(buf, len, 1);

		case '$': case '=': {
			long n;
			size_t hdr = resp_int_line(buf, len, 1, &n);
			if (hdr == 0) {
				return 0;
			}
			if (n < 0) {
				return hdr;
			}
			size_t total = hdr + (size_t)n + 2;
			return total <= len ? total : 0;
		}

		case '*': case '~': case '>': case '%': case '|': {
			long n;
			size_t off = resp_int_line(buf, len, 1, &n);
			if (off == 0) {
				return 0;
			}
			if (n < 0) {
				return off;
			}

			size_t elems = (buf[0] == '%' || buf[0] == '|') ? (size_t)n * 2 : (size_t)n;
			for (size_t e = 0; e < elems; e++) {
				size_t c = resp_scan(buf + off, len - off);
				if (c == 0) {
					return 0;
				}
				off += c;
			}

			if (buf[0] == '|') {
				size_t c = resp_scan(buf + off, len - off);
				if (c == 0) {
					return 0;
				}
				off += c;
			}

			return off;
		}

		default:
			return resp_line_end(buf, len, 1);
	}
}

size_t redis_resp_frame_len(const char *buf, size_t len)
{
	return resp_scan(buf, len);
}

/* Close and free a pooled connection. */
static void redis_pool_free_conn(RedisSock *sock)
{
	if (sock == NULL) {
		return;
	}

	redis_sock_disconnect(sock, 0, 1);
	redis_free_socket(sock);
}

/* Build a fresh, opened connection by replaying the constructor options.
 * Returns a READY RedisSock, or NULL on failure. The pool owns its lifetime, so
 * persistence is forced off. Shared by the checkout factory and the mux lanes. */
static RedisSock *redis_pool_connect(const redis_async_pool *rp)
{
	/* The pool is configured entirely through the constructor options array
	 * (connect() is rejected in pool mode), so the loopback default below is
	 * always overridden by `opts` whenever a host was supplied. */
	RedisSock *sock = redis_sock_create(ZEND_STRL("127.0.0.1"), 6379, 0, 0, 0, NULL, 0);
	if (sock == NULL) {
		return NULL;
	}

	sock->pooled = 1;

	if (rp->opts != NULL && redis_sock_configure(sock, rp->opts) != SUCCESS) {
		redis_pool_free_conn(sock);
		return NULL;
	}

	/* Before connecting: read timeout and keepalive are applied at connect time. */
	redis_pool_copy_opts(rp->template_sock, sock);
	sock->opt_gen = rp->opt_gen;

	sock->persistent = 0;

	if (redis_sock_server_open(sock) != SUCCESS) {
		redis_pool_free_conn(sock);
		return NULL;
	}

	return sock;
}

/* Tear down a multiplex lane: stop poll events, drain any leftover waiters,
 * drop the connection, free buffers. */
static void redis_mux_lane_free(redis_mux_t *lane)
{
	if (lane == NULL) {
		return;
	}

	if (lane->poll_ev != NULL) {
		if (lane->armed != 0) {
			lane->poll_ev->base.stop(&lane->poll_ev->base);
		}
		lane->poll_ev->base.dispose(&lane->poll_ev->base);
	}

	/* Drain any leftover waiters (e.g. abandoned ones whose reply never arrived)
	 * so their futures are released and nodes freed. */
	redis_mux_waiter_t *w = lane->head;
	while (w != NULL) {
		redis_mux_waiter_t *next = w->next;
		ZEND_ASYNC_EVENT_RELEASE(&w->future->event);
		efree(w);
		w = next;
	}

	smart_string_free(&lane->out_buf);
	smart_string_free(&lane->in_buf);
	redis_pool_free_conn(lane->sock);
	efree(lane);
}

/*
 * Multiplex command path (v0: N lanes, plain TCP — see TRUE_ASYNC_POOL.md §9b).
 */

/* Underlying socket fd of a lane (for non-blocking send/recv in the pump). */
static php_socket_t redis_mux_fd(RedisSock *sock)
{
	php_socket_t fd = -1;

	if (sock->stream == NULL) {
		return -1;
	}

	php_stream_cast(sock->stream, PHP_STREAM_AS_FD_FOR_SELECT | PHP_STREAM_CAST_INTERNAL,
		(void *)&fd, 0);
	return fd;
}

/* Re-arm the lane's single poll handle to what it currently needs: READABLE
 * while replies are pending, WRITABLE while bytes await sending. One handle per
 * fd — two (a separate read and write watch) would conflict in libuv. */
static void redis_mux_update_poll(redis_mux_t *lane)
{
	async_poll_event want = 0;
	if (lane->in_flight > 0) {
		want |= ASYNC_READABLE;
	}
	if (lane->out_buf.len > 0) {
		want |= ASYNC_WRITABLE;
	}

	if (want == lane->armed) {
		return;
	}

	if (lane->armed != 0) {
		lane->poll_ev->base.stop(&lane->poll_ev->base);
	}
	if (want != 0) {
		lane->poll_ev->events = want;
		lane->poll_ev->base.start(&lane->poll_ev->base);
	}
	lane->armed = want;
}

/* Send as much of out_buf as the socket accepts right now (non-blocking, never
 * parks). Any leftover stays buffered for the WRITABLE drain. Returns false on a
 * hard error: the socket will never accept the rest. */
static bool redis_mux_flush(redis_mux_t *lane)
{
	while (lane->out_buf.len > 0) {
		const ssize_t n = send(lane->fd, lane->out_buf.c, lane->out_buf.len, MSG_DONTWAIT | MSG_NOSIGNAL);
		if (n <= 0) {
			return n == 0 || REDIS_WOULD_BLOCK();
		}
		if ((size_t)n < lane->out_buf.len) {
			memmove(lane->out_buf.c, lane->out_buf.c + (size_t)n, lane->out_buf.len - (size_t)n);
		}
		lane->out_buf.len -= (size_t)n;
	}

	if (lane->unsent != NULL) {
		const zend_hrtime_t now = zend_hrtime();
		for (redis_mux_waiter_t *w = lane->unsent; w != NULL; w = w->next) {
			w->sent_at = now;
		}
		lane->unsent = NULL;
	}

	return true;
}

/* A lane's connection dropped (peer close or hard error): stop the poll, fail
 * every still-pending sender so it wakes and throws, and close the socket. The
 * lane is left empty (no waiters, no buffered bytes) so a reconnect starts with
 * a FIFO that matches the new wire: a byte or waiter left over would shift
 * every later reply by one. The RedisSock stays for senders that already got a
 * reply and parse it after this. */
static void redis_mux_lane_kill(redis_mux_t *lane)
{
	if (lane->armed != 0) {
		lane->poll_ev->base.stop(&lane->poll_ev->base);   /* safe inside its own callback */
		lane->armed = 0;
	}

	redis_mux_waiter_t *w = lane->head;
	while (w != NULL) {
		redis_mux_waiter_t *next = w->next;

		if (w->abandoned) {
			/* The sender is gone; nobody else holds this node. */
			ZEND_ASYNC_EVENT_RELEASE(&w->future->event);
			efree(w);
		} else {
			zval nul;
			ZVAL_NULL(&nul);
			w->lane_failed = true;
			w->detached = true;
			w->next = NULL;
			ZEND_FUTURE_COMPLETE(w->future, &nul);
		}

		w = next;
	}

	lane->head = NULL;
	lane->tail = NULL;
	lane->unsent = NULL;
	lane->in_flight = 0;
	lane->out_buf.len = 0;
	lane->in_buf.len = 0;

	redis_sock_disconnect(lane->sock, 1, 1);
	lane->dead = true;
	lane->fd = -1;
}

/* Drain complete replies (non-blocking) and resolve waiters' futures FIFO.
 * Returns false if the connection dropped (the lane was killed). */
static bool redis_mux_drain(redis_mux_t *lane)
{
	char tmp[16384];
	bool died = false;

	for (;;) {
		const ssize_t n = recv(lane->fd, tmp, sizeof(tmp), MSG_DONTWAIT);
		if (n > 0) {
			lane->last_recv = zend_hrtime();
			smart_string_appendl(&lane->in_buf, tmp, (size_t)n);
			if ((size_t)n < sizeof(tmp)) {
				break;
			}
			continue;
		}
		if (n == 0) {
			died = true;   /* peer closed the connection */
		} else if (!REDIS_WOULD_BLOCK()) {
			died = true;   /* hard error */
		}
		break;
	}

	size_t off = 0;
	while (lane->head != NULL) {
		const size_t flen = redis_resp_frame_len(lane->in_buf.c + off, lane->in_buf.len - off);
		if (flen == 0) {
			break;
		}

		redis_mux_waiter_t *w = lane->head;
		lane->head = w->next;
		if (lane->head == NULL) {
			lane->tail = NULL;
		}
		if (UNEXPECTED(lane->unsent == w)) {
			lane->unsent = w->next;
		}
		lane->in_flight--;

		/* Deliver the reply unless the sender was cancelled; either way the
		 * bytes are consumed in order so the stream stays in sync. A delivered
		 * node is the sender's to free: it may still be queued to resume, and a
		 * cancellation landing before it runs must find the node alive. */
		if (!w->abandoned) {
			zval frame;
			ZVAL_STR(&frame, zend_string_init(lane->in_buf.c + off, flen, 0));
			w->detached = true;
			ZEND_FUTURE_COMPLETE(w->future, &frame);
			zval_ptr_dtor(&frame);
		} else {
			ZEND_ASYNC_EVENT_RELEASE(&w->future->event);   /* the waiter's future ref */
			efree(w);
		}

		off += flen;
	}

	if (off > 0) {
		if (off < lane->in_buf.len) {
			memmove(lane->in_buf.c, lane->in_buf.c + off, lane->in_buf.len - off);
		}
		lane->in_buf.len -= off;
	}

	if (died) {
		redis_mux_lane_kill(lane);   /* fail the rest; lane is now dead */
		return false;
	}

	return true;
}

/* Combined reactor I/O callback: send what we can, drain what arrived, then
 * re-arm the poll for whatever is still outstanding. Runs between coroutines. */
static void redis_mux_io(zend_async_event_t *event, zend_async_event_callback_t *callback,
	void *result, zend_object *exception)
{
	redis_mux_t *lane = *(redis_mux_t **)((char *)event + event->extra_offset);
	const async_poll_event triggered = ((zend_async_poll_event_t *)event)->triggered_events;

	/* A reset reaches the callback as an exception with no readiness flags. The
	 * poll would report nothing more, so the lane must be given up here. */
	bool broken = exception != NULL || (triggered & ASYNC_DISCONNECT);

	if (!broken && (triggered & ASYNC_WRITABLE)) {
		broken = !redis_mux_flush(lane);
	}

	/* Replies that arrived before the connection broke are still delivered. */
	if (broken || (triggered & ASYNC_READABLE)) {
		if (!redis_mux_drain(lane)) {
			return;   /* lane died and was killed; do not re-arm */
		}
	}

	if (broken) {
		redis_mux_lane_kill(lane);
		return;
	}

	redis_mux_update_poll(lane);
}

/* Open one multiplex lane: a fresh connection (replaying the ctor options) plus a
 * combined poll event wired to the I/O callback (armed on demand). Called eagerly
 * at pool construction — the only place a connect may block/suspend — so the
 * command path never opens a lane (and never suspends to connect). Returns NULL
 * on failure; the constructor then fails fast. */
/* Bind a lane to an opened connection: its fd and a fresh poll event wired to
 * the I/O callback (armed on demand). A poll event is tied to one fd, so a
 * reconnected lane gets a new one. Returns false if the event cannot be made. */
static bool redis_mux_lane_attach(redis_mux_t *lane, RedisSock *sock)
{
	lane->sock = sock;
	lane->fd = redis_mux_fd(sock);
	lane->armed = 0;

	zend_async_poll_event_t *ev =
		ZEND_ASYNC_NEW_SOCKET_EVENT_EX(lane->fd, ASYNC_READABLE, sizeof(redis_mux_t *));
	if (ev == NULL) {
		return false;
	}

	*(redis_mux_t **)((char *)&ev->base + ev->base.extra_offset) = lane;
	ev->base.add_callback(&ev->base, ZEND_ASYNC_EVENT_CALLBACK(redis_mux_io));
	lane->poll_ev = ev;

	return true;
}

static redis_mux_t *redis_mux_lane_open(redis_async_pool *rp)
{
	RedisSock *sock = redis_pool_connect(rp);
	if (sock == NULL) {
		return NULL;
	}

	redis_mux_t *lane = ecalloc(1, sizeof(*lane));
	lane->pool = rp;

	if (!redis_mux_lane_attach(lane, sock)) {
		redis_mux_lane_free(lane);
		return NULL;
	}

	return lane;
}

/* Reconnect a dead lane. The connect suspends the calling coroutine, so the
 * lane is marked connecting for the duration: a concurrent picker skips it
 * instead of opening a second socket for it. Returns false on failure, which
 * holds the lane back for REDIS_MUX_RETRY_INTERVAL_NS. */
static bool redis_mux_lane_reconnect(redis_async_pool *rp, redis_mux_t *lane)
{
	/* The old event was only stopped by kill (inside its own callback); this
	 * runs outside it, so it can be disposed now, before the new socket may
	 * reuse the old fd number. */
	if (lane->poll_ev != NULL) {
		lane->poll_ev->base.dispose(&lane->poll_ev->base);
		lane->poll_ev = NULL;
	}

	lane->connecting = true;
	RedisSock *sock = redis_pool_connect(rp);
	lane->connecting = false;

	if (sock == NULL) {
		/* A cancelled caller says nothing about Redis: leave the lane due. */
		if (!redis_pool_exception_is_cancellation(EG(exception))) {
			lane->retry_at = zend_hrtime() + REDIS_MUX_RETRY_INTERVAL_NS;
		}
		return false;
	}

	redis_pool_free_conn(lane->sock);

	if (!redis_mux_lane_attach(lane, sock)) {
		/* Keep a disconnected sock on the lane: it must never be NULL. */
		redis_sock_disconnect(sock, 1, 1);
		lane->retry_at = zend_hrtime() + REDIS_MUX_RETRY_INTERVAL_NS;
		return false;
	}

	lane->dead = false;
	return true;
}

/* Remove a waiter that is still queued, e.g. because it was cancelled before a
 * reconnect wakeup. */
static void redis_mux_wait_remove(redis_async_pool *rp, redis_mux_wait_t *w)
{
	if (!w->queued) {
		return;
	}

	redis_mux_wait_t *prev = NULL;
	for (redis_mux_wait_t *cur = rp->wait_head; cur != NULL; prev = cur, cur = cur->next) {
		if (cur == w) {
			if (prev != NULL) {
				prev->next = cur->next;
			} else {
				rp->wait_head = cur->next;
			}
			if (rp->wait_tail == cur) {
				rp->wait_tail = prev;
			}
			break;
		}
	}

	w->queued = false;
	w->next = NULL;
}

/* Wake every picker parked on a lane reconnecting; each re-scans the lanes
 * instead of failing while all of them are momentarily connecting. */
static void redis_mux_wait_notify(redis_async_pool *rp)
{
	redis_mux_wait_t *w = rp->wait_head;
	rp->wait_head = NULL;
	rp->wait_tail = NULL;

	while (w != NULL) {
		redis_mux_wait_t *next = w->next;
		w->queued = false;
		w->next = NULL;
		w->trigger->trigger(w->trigger);
		w = next;
	}
}

/* Park the current coroutine until a reconnect attempt finishes or fails. */
static bool redis_mux_wait_for_change(redis_async_pool *rp)
{
	zend_coroutine_t *coro = ZEND_ASYNC_CURRENT_COROUTINE;
	zend_async_trigger_event_t *trigger = ZEND_ASYNC_NEW_TRIGGER_EVENT();
	if (UNEXPECTED(trigger == NULL)) {
		return false;
	}

	redis_mux_wait_t *w = ecalloc(1, sizeof(*w));
	w->trigger = trigger;
	w->queued = true;
	if (rp->wait_tail != NULL) {
		rp->wait_tail->next = w;
	} else {
		rp->wait_head = w;
	}
	rp->wait_tail = w;

	ZEND_ASYNC_WAKER_NEW(coro);
	if (UNEXPECTED(EG(exception) != NULL)) {
		redis_mux_wait_remove(rp, w);
		trigger->base.dispose(&trigger->base);
		efree(w);
		return false;
	}

	zend_async_resume_when(coro, &trigger->base, false, zend_async_waker_callback_resolve, NULL);
	ZEND_ASYNC_SUSPEND();
	zend_async_waker_clean(coro);

	if (w->queued) {
		redis_mux_wait_remove(rp, w);
	}
	trigger->base.dispose(&trigger->base);
	efree(w);

	return EG(exception) == NULL;
}

/* An idle lane has no armed poll, so a peer close would otherwise be noticed
 * only after the next command was written to it. Peek once before handing an
 * idle lane a command: a readable socket with no pending replies that returns
 * EOF (or a hard error) is a dropped connection and is reconnected first. */
static bool redis_mux_lane_idle_and_closed(redis_mux_t *lane)
{
	if (lane->fd < 0) {
		return true;
	}
	if (lane->in_flight > 0 || lane->out_buf.len > 0 || lane->armed != 0) {
		return false;
	}

	char byte;
	ssize_t n = recv(lane->fd, &byte, 1, MSG_PEEK | MSG_DONTWAIT);
	if (n == 0) {
		return true;
	}
	if (n < 0 && !REDIS_WOULD_BLOCK()) {
		return true;
	}

	return false;
}

/* Pick the live lane with the fewest in-flight replies. A dead lane is
 * reconnected first, at most one per pick and only once its retry time has
 * come; a lane another coroutine is reconnecting is skipped, and if every lane
 * is reconnecting the caller waits for one attempt to finish rather than
 * failing with "no multiplex lane is connected". NULL means no lane is
 * connected and none is being reconnected. */
static redis_mux_t *redis_mux_pick(redis_async_pool *rp)
{
	for (;;) {
		redis_mux_t *best = NULL;
		redis_mux_t *revive = NULL;
		bool connecting = false;
		const zend_hrtime_t now = zend_hrtime();

		for (uint32_t i = 0; i < rp->lane_count; i++) {
			redis_mux_t *l = rp->lanes[i];
			if (l == NULL) {
				continue;
			}
			if (l->connecting) {
				connecting = true;
				continue;
			}

			if (!l->dead && redis_mux_lane_idle_and_closed(l)) {
				redis_mux_lane_kill(l);
			}

			if (l->dead) {
				if (revive == NULL && now >= l->retry_at) {
					revive = l;
				}
				continue;
			}

			if (best == NULL || l->in_flight < best->in_flight) {
				best = l;
			}
		}

		if (revive != NULL) {
			const bool reconnected = redis_mux_lane_reconnect(rp, revive);
			redis_mux_wait_notify(rp);

			if (reconnected) {
				return revive;
			}

			/* The connect suspended: the caller may have been cancelled, and `best`
			 * may have dropped meanwhile. */
			if (redis_pool_exception_is_cancellation(EG(exception))) {
				return NULL;
			}
			if (best == NULL || best->dead) {
				return NULL;
			}

			/* A handshake error (AUTH/SELECT read failure) concerns the dead lane only. */
			zend_clear_exception();
			return best;
		}

		if (best != NULL) {
			return best;
		}

		if (connecting) {
			if (redis_pool_exception_is_cancellation(EG(exception)) || !redis_mux_wait_for_change(rp)) {
				return NULL;
			}
			continue;
		}

		return NULL;
	}
}

/* Materialize a framed reply into return_value by feeding it to the ordinary
 * (atomic) phpredis parser through a read-only memory stream. */
static void redis_mux_materialize(redis_mux_t *lane, zend_string *frame,
	FailableResultCallback resp_cb, void *ctx, INTERNAL_FUNCTION_PARAMETERS)
{
	php_stream *real = lane->sock->stream;
	php_stream *mem = php_stream_memory_open(TEMP_STREAM_READONLY, frame);

	lane->sock->stream = mem;
	resp_cb(INTERNAL_FUNCTION_PARAM_PASSTHRU, lane->sock, NULL, ctx);
	lane->sock->stream = real;

	php_stream_close(mem);
}

/* Suspend the current coroutine until the pump resolves `future`, then
 * materialize the reply. Ownership: the future is resolved (not freed) by the
 * wake callback, which delivers the reply into the coroutine's waker
 * (waker->result) — we read it there, not from future->result. resume_when
 * borrows the future; waker_clean releases that borrow and the result. The
 * future's own ref is owned by the waiter and released by the pump.
 * read_timeout means what it does for a stream read: no byte arrived for that
 * long since the command was sent (the pump sends it later than it is queued,
 * much later in a busy worker). Replies come in order, so on a lane that still
 * receives this one gets closer; a silent lane is stalled for every sender and is
 * dropped, as a private connection is after a read timeout.
 * Returns true on a delivered reply, false if it was not delivered — the sender
 * was cancelled (see w->abandoned) or the lane died (see w->lane_failed). */
static bool redis_mux_await(redis_mux_t *lane, redis_mux_waiter_t *w,
	FailableResultCallback resp_cb, void *ctx, INTERNAL_FUNCTION_PARAMETERS)
{
	zend_coroutine_t *coro = ZEND_ASYNC_CURRENT_COROUTINE;
	zend_future_t *future = w->future;
	const double read_timeout = lane->sock->read_timeout;
	const zend_hrtime_t timeout = read_timeout > 0 ? (zend_hrtime_t)(read_timeout * 1e9) : 0;

	ZEND_FUTURE_SET_USED(future);
	ZEND_FUTURE_SET_EXCEPTION_CAUGHT(future);

	for (;;) {
		zend_ulong wait_ms = 0;

		if (timeout != 0) {
			/* While the waiter is queued the lane is the one it was sent on. */
			const zend_hrtime_t deadline = MAX(w->sent_at, lane->last_recv) + timeout;
			const zend_hrtime_t now = zend_hrtime();

			if (now >= deadline) {
				w->timed_out = true;
				redis_mux_lane_kill(lane);
				return false;
			}

			/* Rounded up; the timer holds milliseconds in an unsigned int. */
			wait_ms = (zend_ulong)MIN((deadline - now) / 1000000 + 1, (zend_hrtime_t)INT_MAX);
		}

		zend_async_waker_new_with_timeout(coro, wait_ms, NULL);
		zend_async_resume_when(coro, &future->event, false,
			zend_async_waker_callback_resolve, NULL);

		ZEND_ASYNC_SUSPEND();

		if (timeout == 0 || w->detached || EG(exception) != NULL) {
			break;
		}

		zend_async_waker_clean(coro);
	}

	const bool delivered = EG(exception) == NULL
		&& coro->waker != NULL
		&& Z_TYPE(coro->waker->result) == IS_STRING;

	if (delivered) {
		redis_mux_materialize(lane, Z_STR(coro->waker->result), resp_cb, ctx,
			INTERNAL_FUNCTION_PARAM_PASSTHRU);
	}

	zend_async_waker_clean(coro);
	return delivered;
}

bool redis_pool_should_mux(redis_object *redis)
{
	const redis_async_pool *rp = redis->pool;
	if (rp == NULL || rp->lane_count == 0) {
		return false;
	}

	if (ZEND_ASYNC_CURRENT_COROUTINE == NULL) {
		return false;   /* mux needs a coroutine to suspend on the reply */
	}

	/* Skip mux while the coroutine holds a pinned checkout connection
	 * (mid MULTI/WATCH/SUBSCRIBE) — that sequence stays on its private conn —
	 * or still owes a SELECT to a replacement: lanes sit on the default DB. */
	const redis_pool_binding_t *binding = redis_pool_current_binding(rp);
	return binding == NULL || (binding->conn == NULL && !binding->db_pending);
}

void redis_mux_dispatch(redis_object *redis, char *cmd, int cmd_len,
	FailableResultCallback resp_cb, void *ctx, INTERNAL_FUNCTION_PARAMETERS)
{
	redis_async_pool *rp = redis->pool;
	redis_mux_t *lane = redis_mux_pick(rp);
	if (UNEXPECTED(lane == NULL)) {
		/* "Connection lost" is the phrase clients such as Laravel match to
		 * treat the error as a lost connection; a handshake error from the
		 * reconnect becomes its previous. */
		if (!redis_pool_exception_is_cancellation(EG(exception))) {
			REDIS_THROW_EXCEPTION("Connection lost: no Redis pool multiplex lane is connected", 0);
		}
		efree(cmd);
		RETURN_FALSE;
	}

	/* The command was built with the template's options, the reply is parsed with
	 * the lane's: both must be on the same generation. */
	redis_pool_sync_opts(rp, lane->sock);

	/* The future's single ref belongs to the waiter: the pump or kill releases it
	 * for an abandoned waiter, the sender for a detached one, pool destroy for
	 * whatever is still queued. resume_when borrows it for the await. */
	zend_future_t *future = ZEND_ASYNC_NEW_FUTURE(false);

	redis_mux_waiter_t *w = ecalloc(1, sizeof(*w));
	w->future = future;
	w->sent_at = zend_hrtime();

	/* Queue the command and register the waiter in one synchronous step — no yield
	 * between, so FIFO order == wire order. The sender does no socket I/O: it only
	 * arms the poll; the reactor callback owns all send/recv. */
	if (lane->tail != NULL) {
		lane->tail->next = w;
	} else {
		lane->head = w;
	}
	lane->tail = w;
	if (lane->unsent == NULL) {
		lane->unsent = w;
	}
	lane->in_flight++;

	smart_string_appendl(&lane->out_buf, cmd, cmd_len);
	efree(cmd);
	redis_mux_update_poll(lane);

	const bool delivered = redis_mux_await(lane, w, resp_cb, ctx, INTERNAL_FUNCTION_PARAM_PASSTHRU);

	if (!w->detached) {
		/* Cancelled before the reply arrived: the waiter is still queued. Abandon
		 * it so the pump discards the reply (in order) and frees it.
		 * EG(exception) (the cancellation) propagates. */
		w->abandoned = true;
		return;
	}

	/* The pump or kill took the waiter off the FIFO: the node and the future's
	 * ref are ours, also when a cancellation woke us after the reply came. */
	const bool lane_failed = w->lane_failed;
	const bool timed_out = w->timed_out;
	ZEND_ASYNC_EVENT_RELEASE(&w->future->event);
	efree(w);

	if (timed_out) {
		const RedisSock *sock = lane->sock;
		if (sock->port < 0) {
			zend_throw_exception_ex(redis_exception_ce, 0, "read error on connection to %s", ZSTR_VAL(sock->host));
		} else {
			zend_throw_exception_ex(redis_exception_ce, 0, "read error on connection to %s:%d",
				ZSTR_VAL(sock->host), sock->port);
		}
		RETURN_FALSE;
	}

	if (!delivered && lane_failed && EG(exception) == NULL) {
		REDIS_THROW_EXCEPTION("Connection lost on a Redis pool multiplex lane", 0);
		RETURN_FALSE;
	}
}

/*
 * Pool resource handlers
 */

/* Factory: build a fresh connection by replaying the constructor options. */
static bool redis_pool_factory(zend_async_pool_t *pool, zval *result)
{
	redis_async_pool *rp = (redis_async_pool *)pool->user_data;

	if (UNEXPECTED(rp == NULL)) {
		return false;
	}

	RedisSock *sock = redis_pool_connect(rp);
	if (UNEXPECTED(sock == NULL)) {
		return false;
	}

	ZVAL_PTR(result, sock);
	return true;
}

/* Destructor: close a connection removed from the pool. */
static void redis_pool_destructor(zend_async_pool_t *pool, zval *resource)
{
	redis_pool_free_conn(Z_PTR_P(resource));
}

/* A link that cannot serve another command: its socket is gone (a failed
 * command, a lost connection, or close()), or a read or write on it was cut
 * short and the wire is out of sync. Its MULTI/WATCH state pins nothing any more. */
static bool redis_pool_conn_is_dead(const RedisSock *sock)
{
	return sock->stream == NULL || sock->status == REDIS_SOCK_STATUS_FAILED || sock->out_of_sync;
}

/* Healthcheck: cheap liveness probe. */
static bool redis_pool_healthcheck(zend_async_pool_t *pool, zval *resource)
{
	RedisSock *sock = Z_PTR_P(resource);

	if (UNEXPECTED(sock == NULL || redis_pool_conn_is_dead(sock))) {
		return false;
	}

	return php_stream_eof(sock->stream) == 0;
}

/* Before acquire: refuse a connection that has gone bad. */
static bool redis_pool_before_acquire(zend_async_pool_t *pool, zval *resource)
{
	RedisSock *sock = Z_PTR_P(resource);

	return sock != NULL && !redis_pool_conn_is_dead(sock);
}

/* Before release: recycle only clean, atomic connections on the default DB
 * whose last reply was read to its end.
 * Anything still stateful is dropped rather than leak state to the next
 * borrower. The pin predicate normally prevents reaching here dirty — this is
 * the force-release safety net (coroutine finalized mid-sequence). */
static bool redis_pool_before_release(zend_async_pool_t *pool, zval *resource)
{
	const redis_async_pool *rp = (const redis_async_pool *)pool->user_data;
	RedisSock *sock = Z_PTR_P(resource);

	if (sock == NULL || redis_pool_conn_is_dead(sock)) {
		return false;
	}

	/* A parser that gave up on a reply it did not expect leaves the rest in the
	 * buffer, where the next borrower would read it as its own reply. */
	if (sock->stream->readpos < sock->stream->writepos) {
		return false;
	}

	/* Recycle only clean connections; drop anything still stateful. */
	return rp == NULL || !redis_conn_is_pinned(rp, sock);
}

/*
 * Binding callbacks — registered once per coroutine per pool.
 */

/* Dispose: free the binding once the coroutine event cleans up callbacks. */
static void redis_pool_binding_dispose(
	zend_async_event_callback_t *callback,
	zend_async_event_t *event)
{
	efree(callback);
}

/* On coroutine finalize: return a still-held connection to the pool. */
static void redis_pool_binding_on_coroutine_finish(
	zend_async_event_t *event,
	zend_async_event_callback_t *callback,
	void *result,
	zend_object *exception)
{
	redis_pool_binding_t *binding = (redis_pool_binding_t *)callback;

	/* Pool already destroyed — nothing to do. */
	if (binding->pool == NULL) {
		return;
	}

	if (binding->conn != NULL) {
		zval conn_zval;
		ZVAL_PTR(&conn_zval, binding->conn);
		ZEND_ASYNC_POOL_RELEASE(binding->pool->async_pool, &conn_zval);
		binding->conn = NULL;
	}

	if (binding->pool->bindings != NULL) {
		zend_hash_index_del(binding->pool->bindings, binding->coro_key);
	}
}

/*
 * Public API
 */

int redis_pool_create(redis_object *redis, HashTable *opts)
{
	if (opts == NULL) {
		return SUCCESS;
	}

	zval *zpool = zend_hash_str_find(opts, ZEND_STRL("pool"));
	if (zpool == NULL) {
		return SUCCESS;
	}

	ZVAL_DEREF(zpool);
	if (Z_TYPE_P(zpool) != IS_ARRAY) {
		REDIS_THROW_EXCEPTION("Invalid 'pool' option (expected array)", 0);
		return FAILURE;
	}

	HashTable *ph = Z_ARRVAL_P(zpool);
	zval *zv;

	zv = zend_hash_str_find(ph, ZEND_STRL("enabled"));
	if (zv == NULL || !zend_is_true(zv)) {
		return SUCCESS;
	}

	if (zend_async_new_pool_fn == NULL) {
		REDIS_THROW_EXCEPTION("Redis pool requires the async runtime (ext/async)", 0);
		return FAILURE;
	}

	zend_long min_size = 0, max_size = 10, mux = 0;

	if ((zv = zend_hash_str_find(ph, ZEND_STRL("min"))) != NULL) {
		min_size = zval_get_long(zv);
	}

	if ((zv = zend_hash_str_find(ph, ZEND_STRL("max"))) != NULL) {
		max_size = zval_get_long(zv);
	}

	if ((zv = zend_hash_str_find(ph, ZEND_STRL("mux"))) != NULL) {
		mux = zval_get_long(zv);
	}

	if (min_size < 0) min_size = 0;
	if (max_size < 1) max_size = 1;
	if (max_size < min_size) max_size = min_size;
	if (mux < 0) mux = 0;

	redis_async_pool *rp = ecalloc(1, sizeof(*rp));

	rp->async_pool = ZEND_ASYNC_NEW_POOL(
		redis_pool_factory,
		redis_pool_destructor,
		redis_pool_healthcheck,
		redis_pool_before_acquire,
		redis_pool_before_release,
		(uint32_t)min_size,
		(uint32_t)max_size,
		0);

	if (UNEXPECTED(rp->async_pool == NULL)) {
		efree(rp);
		REDIS_THROW_EXCEPTION("Failed to create Redis connection pool", 0);
		return FAILURE;
	}

	rp->async_pool->user_data = rp;

	rp->bindings = emalloc(sizeof(HashTable));
	zend_hash_init(rp->bindings, 8, NULL, NULL, 0);

	rp->opts = zend_array_dup(opts);
	rp->db_default = redis->sock ? redis->sock->dbNumber : 0;
	rp->template_sock = redis->sock;
	redis->pool = rp;

	/* Pre-open all multiplex lanes here, in the constructor. Fail fast: any
	 * failure tears down the whole pool. A lane that drops later is reconnected
	 * by the next command that picks it (redis_mux_pick). */
	if (mux > 0) {
		rp->lane_count = (uint32_t)mux;
		rp->lanes = ecalloc(rp->lane_count, sizeof(redis_mux_t *));

		for (uint32_t i = 0; i < rp->lane_count; i++) {
			rp->lanes[i] = redis_mux_lane_open(rp);

			if (UNEXPECTED(rp->lanes[i] == NULL)) {
				redis_pool_destroy(redis);
				REDIS_THROW_EXCEPTION("Redis pool: failed to open multiplex lane", 0);
				return FAILURE;
			}
		}
	}

	return SUCCESS;
}

void redis_pool_destroy(redis_object *redis)
{
	redis_async_pool *rp = redis->pool;

	if (rp == NULL) {
		return;
	}

	/* Detach all bindings: release active connections, invalidate the rest. */
	if (rp->bindings != NULL) {
		redis_pool_binding_t *binding;
		ZEND_HASH_FOREACH_PTR(rp->bindings, binding) {
			if (binding->conn != NULL) {
				zval conn_zval;
				ZVAL_PTR(&conn_zval, binding->conn);
				ZEND_ASYNC_POOL_RELEASE(rp->async_pool, &conn_zval);
				binding->conn = NULL;
			}

			if (!binding->has_coro_callback) {
				efree(binding);
			} else {
				/* Coroutine callback will no-op; dispose frees the binding. */
				binding->pool = NULL;
			}
		} ZEND_HASH_FOREACH_END();

		zend_hash_destroy(rp->bindings);
		efree(rp->bindings);
		rp->bindings = NULL;
	}

	if (rp->lanes != NULL) {
		for (uint32_t i = 0; i < rp->lane_count; i++) {
			redis_mux_lane_free(rp->lanes[i]);
		}
		efree(rp->lanes);
		rp->lanes = NULL;
	}

	if (rp->wrapper != NULL) {
		OBJ_RELEASE(rp->wrapper);
		rp->wrapper = NULL;
	}

	if (rp->async_pool != NULL) {
		ZEND_ASYNC_POOL_CLOSE(rp->async_pool);
		ZEND_ASYNC_EVENT_RELEASE(&rp->async_pool->event);
		rp->async_pool = NULL;
	}

	if (rp->opts != NULL) {
		zend_array_release(rp->opts);
		rp->opts = NULL;
	}

	efree(rp);
	redis->pool = NULL;
}

/* Return a dead link to the pool, which destroys it in before_release. The DB
 * the coroutine had selected on it is kept in the binding until a replacement
 * has selected it, so a failed acquire cannot move the coroutine to db_default. */
static void redis_pool_drop_dead_conn(redis_async_pool *rp, redis_pool_binding_t *binding)
{
	if (binding->conn->dbNumber != rp->db_default) {
		binding->db_pending = true;
		binding->wanted_db = binding->conn->dbNumber;
	}

	zval conn_zval;
	ZVAL_PTR(&conn_zval, binding->conn);
	binding->conn = NULL;
	ZEND_ASYNC_POOL_RELEASE(rp->async_pool, &conn_zval);
}

/* SELECT the DB a dead link was on. On failure the link is marked dead, still
 * carrying the wanted DB, so the next command drops it and tries again. */
static int redis_pool_reselect_db(redis_pool_binding_t *binding, int no_throw)
{
	RedisSock *sock = binding->conn;
	sock->dbNumber = binding->wanted_db;

	if (redis_select_db(sock) == 0) {
		binding->db_pending = false;
		return SUCCESS;
	}

	redis_sock_disconnect(sock, 1, 1);
	sock->status = REDIS_SOCK_STATUS_FAILED;

	if (!no_throw && !EG(exception)) {
		REDIS_THROW_EXCEPTION("SELECT failed while reconnecting", 0);
	}

	return FAILURE;
}

RedisSock *redis_pool_acquire_conn(redis_object *redis, int no_throw)
{
	redis_async_pool *rp = redis->pool;
	zend_coroutine_t *coro = ZEND_ASYNC_CURRENT_COROUTINE;
	const zend_ulong coro_key = coro ? redis_pool_coro_key(coro) : 0;

	redis_pool_binding_t *binding = zend_hash_index_find_ptr(rp->bindings, coro_key);

	if (binding != NULL) {
		/* Reuse the connection already checked out for this coroutine. A dead
		 * one stays for no_throw callers (close(), getters: no I/O there) and
		 * while a subscribe loop up the stack still reads it. */
		if (EXPECTED(binding->conn != NULL)) {
			if (EXPECTED(!redis_pool_conn_is_dead(binding->conn))
				|| no_throw || binding->conn->subscribe_depth > 0) {
				redis_pool_sync_opts(rp, binding->conn);
				return binding->conn;
			}

			/* The command that killed the link has already reported it; give the
			 * slot back first, so a pool at max can hand out the replacement. */
			redis_pool_drop_dead_conn(rp, binding);
		}

		/* A replacement would owe a SELECT, which is I/O no_throw callers do not do. */
		if (UNEXPECTED(binding->db_pending) && no_throw) {
			return NULL;
		}

		zval resource;
		if (UNEXPECTED(!ZEND_ASYNC_POOL_ACQUIRE(rp->async_pool, &resource, 0))) {
			if (!no_throw) {
				REDIS_THROW_EXCEPTION("Redis pool: failed to acquire connection", 0);
			}
			return NULL;
		}

		binding->conn = Z_PTR(resource);
		redis_pool_sync_opts(rp, binding->conn);

		if (UNEXPECTED(binding->db_pending) && redis_pool_reselect_db(binding, no_throw) != SUCCESS) {
			return NULL;
		}

		return binding->conn;
	}

	/* First acquire for this coroutine — create the binding. */
	zval resource;
	if (UNEXPECTED(!ZEND_ASYNC_POOL_ACQUIRE(rp->async_pool, &resource, 0))) {
		if (!no_throw) {
			REDIS_THROW_EXCEPTION("Redis pool: failed to acquire connection", 0);
		}
		return NULL;
	}

	binding = ecalloc(1, sizeof(*binding));
	binding->event.callback = redis_pool_binding_on_coroutine_finish;
	binding->event.dispose = redis_pool_binding_dispose;
	binding->event.ref_count = 1;
	binding->pool = rp;
	binding->conn = Z_PTR(resource);
	binding->coro_key = coro_key;

	zend_hash_index_add_new_ptr(rp->bindings, coro_key, binding);

	/* Register once on the coroutine — released back to the pool on finalize. */
	if (coro != NULL) {
		coro->event.add_callback(&coro->event, &binding->event);
		binding->has_coro_callback = true;
	}

	redis_pool_sync_opts(rp, binding->conn);

	return binding->conn;
}

void redis_pool_options_changed(redis_object *redis)
{
	redis_async_pool *rp = redis->pool;

	if (rp == NULL) {
		return;
	}

	/* Checkout connections re-sync on acquire, lanes on dispatch. */
	rp->opt_gen++;
}

void redis_pool_maybe_release(zval *id)
{
	if (Z_TYPE_P(id) != IS_OBJECT) {
		return;
	}

	redis_object *redis = PHPREDIS_ZVAL_GET_OBJECT(redis_object, id);
	redis_async_pool *rp = redis->pool;

	if (rp == NULL) {
		return;
	}

	redis_pool_binding_t *binding = redis_pool_current_binding(rp);
	if (binding == NULL || binding->conn == NULL) {
		return;
	}

	if (redis_conn_is_pinned(rp, binding->conn)) {
		return;
	}

	zval conn_zval;
	ZVAL_PTR(&conn_zval, binding->conn);
	ZEND_ASYNC_POOL_RELEASE(rp->async_pool, &conn_zval);
	binding->conn = NULL;
}

zend_object *redis_pool_get_wrapper(redis_object *redis)
{
	redis_async_pool *rp = redis->pool;

	if (rp == NULL) {
		return NULL;
	}

	if (rp->wrapper == NULL) {
		rp->wrapper = ZEND_ASYNC_NEW_POOL_OBJ(rp->async_pool);
	}

	return rp->wrapper;
}
