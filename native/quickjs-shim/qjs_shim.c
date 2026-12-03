// A small pointer/int API over QuickJS-ng for intentd-java's FFM binding
// (the Java port of intent-js, which drives the same engine through
// rquickjs). One shim = one runtime + one full context, used by one thread.
//
// Flow: qjs_new -> qjs_install_host (defines __hostRaw, then evaluates the
// bridge script) -> qjs_eval (the wrapped user code; the result promise is
// kept) -> qjs_run_jobs until the promise settles. __hostRaw(json) creates a
// promise, records its resolving functions under a call id, and calls the
// host callback; Java answers later with qjs_settle(id, frame JSON). Errors
// are formatted like rquickjs' CaughtError display.

#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <math.h>

#include "quickjs.h"

typedef void (*qjs_host_cb)(void *shim, int64_t call_id, const char *json, size_t len);

typedef struct {
    int64_t id;
    JSValue resolve;
    JSValue reject;
    int used;
} pending_call;

// A host call waiting for Java to collect it (qjs_next_call). Java polls
// instead of taking an FFM upcall: native-image upcall trampolines are not
// executable on linux-aarch64 (SEGV_ACCERR jumping into the stub).
typedef struct out_call {
    int64_t id;
    char *json;
    size_t len;
    struct out_call *next;
} out_call;

typedef struct {
    JSRuntime *rt;
    JSContext *ctx;
    volatile int interrupt;
    qjs_host_cb cb;
    int64_t next_id;
    pending_call *calls;
    size_t ncalls;
    size_t capcalls;
    JSValue result;
    int has_result;
    out_call *out_head;
    out_call *out_tail;
} qjs_shim;

static int interrupt_handler(JSRuntime *rt, void *opaque) {
    (void) rt;
    return ((qjs_shim *) opaque)->interrupt != 0;
}

void *qjs_new(int64_t memory_limit) {
    qjs_shim *s = calloc(1, sizeof(qjs_shim));
    if (!s) {
        return NULL;
    }
    s->rt = JS_NewRuntime();
    if (!s->rt) {
        free(s);
        return NULL;
    }
    JS_SetInterruptHandler(s->rt, interrupt_handler, s);
    if (memory_limit > 0) {
        JS_SetMemoryLimit(s->rt, (size_t) memory_limit);
    }
    s->ctx = JS_NewContext(s->rt);
    if (!s->ctx) {
        JS_FreeRuntime(s->rt);
        free(s);
        return NULL;
    }
    JS_SetContextOpaque(s->ctx, s);
    s->result = JS_UNDEFINED;
    return s;
}

void qjs_interrupt(void *p, int on) {
    ((qjs_shim *) p)->interrupt = on;
}

void qjs_free(void *p) {
    qjs_shim *s = p;
    if (!s) {
        return;
    }
    for (size_t i = 0; i < s->ncalls; i++) {
        if (s->calls[i].used) {
            JS_FreeValue(s->ctx, s->calls[i].resolve);
            JS_FreeValue(s->ctx, s->calls[i].reject);
        }
    }
    free(s->calls);
    while (s->out_head) {
        out_call *c = s->out_head;
        s->out_head = c->next;
        free(c->json);
        free(c);
    }
    if (s->has_result) {
        JS_FreeValue(s->ctx, s->result);
    }
    JS_FreeContext(s->ctx);
    JS_FreeRuntime(s->rt);
    free(s);
}

void qjs_free_string(char *p) {
    free(p);
}

static char *dup_bytes(const char *p, size_t len, size_t *out_len) {
    char *r = malloc(len + 1);
    if (!r) {
        return NULL;
    }
    memcpy(r, p, len);
    r[len] = 0;
    if (out_len) {
        *out_len = len;
    }
    return r;
}

// ---- error formatting (rquickjs CaughtError / Exception / Value Debug) ----

typedef struct {
    char *buf;
    size_t len;
    size_t cap;
} sbuf;

static void sb_add(sbuf *b, const char *p, size_t n) {
    if (b->len + n + 1 > b->cap) {
        size_t cap = b->cap ? b->cap * 2 : 128;
        while (cap < b->len + n + 1) {
            cap *= 2;
        }
        char *nb = realloc(b->buf, cap);
        if (!nb) {
            return;
        }
        b->buf = nb;
        b->cap = cap;
    }
    memcpy(b->buf + b->len, p, n);
    b->len += n;
    b->buf[b->len] = 0;
}

static void sb_str(sbuf *b, const char *p) {
    sb_add(b, p, strlen(p));
}

// The property as a coerced string (undefined / null / a throwing ToString -> none).
static int coerced_prop(JSContext *ctx, JSValueConst obj, const char *name, sbuf *out) {
    JSValue v = JS_GetPropertyStr(ctx, obj, name);
    if (JS_IsException(v)) {
        JS_FreeValue(ctx, JS_GetException(ctx));
        return 0;
    }
    if (JS_IsUndefined(v) || JS_IsNull(v)) {
        JS_FreeValue(ctx, v);
        return 0;
    }
    size_t len;
    const char *str = JS_ToCStringLen(ctx, &len, v);
    JS_FreeValue(ctx, v);
    if (!str) {
        JS_FreeValue(ctx, JS_GetException(ctx));
        return 0;
    }
    sb_add(out, str, len);
    JS_FreeCString(ctx, str);
    return 1;
}

static void format_exception(JSContext *ctx, JSValueConst err, sbuf *out) {
    sb_str(out, "Error:");
    sbuf msg = {0};
    if (coerced_prop(ctx, err, "message", &msg)) {
        sb_str(out, " ");
        sb_add(out, msg.buf ? msg.buf : "", msg.len);
    }
    free(msg.buf);
    sbuf stack = {0};
    if (coerced_prop(ctx, err, "stack", &stack)) {
        sb_str(out, "\n");
        sb_add(out, stack.buf ? stack.buf : "", stack.len);
    }
    free(stack.buf);
}

// A string for Java to render with Rust's `{:?}`: \x03<byte length>:<bytes>.
static void marked_string(sbuf *out, const char *p, size_t len) {
    char tmp[32];
    snprintf(tmp, sizeof tmp, "\x03%zu:", len);
    sb_str(out, tmp);
    sb_add(out, p, len);
}

static void ptr_debug(sbuf *out, const char *kind, JSValueConst v) {
    char tmp[64];
    snprintf(tmp, sizeof tmp, "%s(%p)", kind, JS_VALUE_GET_PTR(v));
    sb_str(out, tmp);
}

static void format_value_debug(JSContext *ctx, JSValueConst v, sbuf *out) {
    int tag = JS_VALUE_GET_NORM_TAG(v);
    char tmp[64];
    switch (tag) {
        case JS_TAG_UNINITIALIZED: sb_str(out, "Uninitialized\"uninitialized\""); return;
        case JS_TAG_UNDEFINED: sb_str(out, "Undefined\"undefined\""); return;
        case JS_TAG_NULL: sb_str(out, "Null\"null\""); return;
        case JS_TAG_BOOL: sb_str(out, JS_VALUE_GET_BOOL(v) ? "Bool(true)" : "Bool(false)"); return;
        case JS_TAG_INT: snprintf(tmp, sizeof tmp, "Int(%d)", JS_VALUE_GET_INT(v)); sb_str(out, tmp); return;
        case JS_TAG_FLOAT64: {
            // Java formats the f64 with Rust's Debug; mark it.
            double d = JS_VALUE_GET_FLOAT64(v);
            uint64_t bits;
            memcpy(&bits, &d, 8);
            snprintf(tmp, sizeof tmp, "Float(\x01%016llx\x01)", (unsigned long long) bits);
            sb_str(out, tmp);
            return;
        }
        case JS_TAG_STRING:
        case JS_TAG_STRING_ROPE: {
            size_t len;
            const char *s = JS_ToCStringLen(ctx, &len, v);
            sb_str(out, "String(Ok(");
            if (s) {
                marked_string(out, s, len);
                JS_FreeCString(ctx, s);
            }
            sb_str(out, "))");
            return;
        }
        case JS_TAG_SYMBOL: ptr_debug(out, "Symbol", v); return;
        case JS_TAG_BIG_INT:
        case JS_TAG_SHORT_BIG_INT: sb_str(out, "BigInt\"BigInt\""); return;
        case JS_TAG_MODULE: sb_str(out, "Module\"module\""); return;
        case JS_TAG_OBJECT:
            if (JS_IsArray(v)) {
                ptr_debug(out, "Array", v);
            } else if (JS_IsConstructor(ctx, v)) {
                ptr_debug(out, "Constructor", v);
            } else if (JS_IsFunction(ctx, v)) {
                ptr_debug(out, "Function", v);
            } else if (JS_IsPromise(v)) {
                ptr_debug(out, "Promise", v);
            } else if (JS_IsError(v)) {
                sb_str(out, "Exception(\n");
                format_exception(ctx, v, out);
                sb_str(out, ")\n");
            } else if (JS_IsProxy(v)) {
                ptr_debug(out, "Proxy", v);
            } else {
                ptr_debug(out, "Object", v);
            }
            return;
        default: sb_str(out, "Unknown\"unknown\""); return;
    }
}

// rquickjs CaughtError display for a thrown / rejected value.
static char *format_caught(JSContext *ctx, JSValueConst v, size_t *len) {
    sbuf out = {0};
    if (JS_IsObject(v) && JS_IsError(v)) {
        format_exception(ctx, v, &out);
    } else {
        sb_str(&out, "Exception generated by quickjs: ");
        format_value_debug(ctx, v, &out);
        sb_str(&out, "\n");
    }
    if (!out.buf) {
        return dup_bytes("", 0, len);
    }
    *len = out.len;
    return out.buf;
}

// ---- host bridge ----

static JSValue host_raw(JSContext *ctx, JSValueConst this_val, int argc, JSValueConst *argv) {
    (void) this_val;
    qjs_shim *s = JS_GetContextOpaque(ctx);
    size_t len = 0;
    const char *arg = argc > 0 ? JS_ToCStringLen(ctx, &len, argv[0]) : NULL;
    if (!arg) {
        return JS_EXCEPTION;
    }
    JSValue funcs[2];
    JSValue promise = JS_NewPromiseCapability(ctx, funcs);
    if (JS_IsException(promise)) {
        JS_FreeCString(ctx, arg);
        return promise;
    }
    if (s->ncalls == s->capcalls) {
        size_t cap = s->capcalls ? s->capcalls * 2 : 16;
        pending_call *nc = realloc(s->calls, cap * sizeof(pending_call));
        if (!nc) {
            JS_FreeCString(ctx, arg);
            JS_FreeValue(ctx, funcs[0]);
            JS_FreeValue(ctx, funcs[1]);
            JS_FreeValue(ctx, promise);
            return JS_ThrowOutOfMemory(ctx);
        }
        s->calls = nc;
        s->capcalls = cap;
    }
    int64_t id = ++s->next_id;
    s->calls[s->ncalls].id = id;
    s->calls[s->ncalls].resolve = funcs[0];
    s->calls[s->ncalls].reject = funcs[1];
    s->calls[s->ncalls].used = 1;
    s->ncalls++;
    if (s->cb) {
        s->cb(s, id, arg, len);
    } else {
        out_call *c = malloc(sizeof(out_call));
        char *copy = c ? dup_bytes(arg, len, NULL) : NULL;
        if (!copy) {
            free(c);
            JS_FreeCString(ctx, arg);
            JS_FreeValue(ctx, promise);
            return JS_ThrowOutOfMemory(ctx);
        }
        c->id = id;
        c->json = copy;
        c->len = len;
        c->next = NULL;
        if (s->out_tail) {
            s->out_tail->next = c;
        } else {
            s->out_head = c;
        }
        s->out_tail = c;
    }
    JS_FreeCString(ctx, arg);
    return promise;
}

// Evaluate one script; returns 0, or 1 with *err set to the formatted error.
static int eval_plain(qjs_shim *s, const char *code, size_t len, char **err, size_t *err_len) {
    char *src = dup_bytes(code, len, NULL);
    JSValue v = JS_Eval(s->ctx, src, len, "eval_script", JS_EVAL_TYPE_GLOBAL | JS_EVAL_FLAG_STRICT);
    free(src);
    if (JS_IsException(v)) {
        JSValue e = JS_GetException(s->ctx);
        *err = format_caught(s->ctx, e, err_len);
        JS_FreeValue(s->ctx, e);
        return 1;
    }
    JS_FreeValue(s->ctx, v);
    return 0;
}

int qjs_install_host(void *p, qjs_host_cb cb, const char *bridge, size_t len, char **err, size_t *err_len) {
    qjs_shim *s = p;
    s->cb = cb;
    JSValue fn = JS_NewCFunction(s->ctx, host_raw, "__hostRaw", 1);
    JSValue global = JS_GetGlobalObject(s->ctx);
    JS_SetPropertyStr(s->ctx, global, "__hostRaw", fn);
    JS_FreeValue(s->ctx, global);
    return eval_plain(s, bridge, len, err, err_len);
}

// Evaluate the wrapped user code and keep its promise. 0 ok, 1 error (*err).
int qjs_eval(void *p, const char *code, size_t len, char **err, size_t *err_len) {
    qjs_shim *s = p;
    char *src = dup_bytes(code, len, NULL);
    JSValue v = JS_Eval(s->ctx, src, len, "eval_script", JS_EVAL_TYPE_GLOBAL | JS_EVAL_FLAG_STRICT);
    free(src);
    if (JS_IsException(v)) {
        JSValue e = JS_GetException(s->ctx);
        *err = format_caught(s->ctx, e, err_len);
        JS_FreeValue(s->ctx, e);
        return 1;
    }
    s->result = v;
    s->has_result = 1;
    return 0;
}

// Run pending jobs; then: 0 pending, 1 fulfilled (*out = string), 2 rejected
// (*out = formatted error), 3 a job threw outside the promise (*out = error),
// 4 the result is not a promise.
int qjs_run_jobs(void *p, char **out, size_t *out_len) {
    qjs_shim *s = p;
    JSContext *jctx;
    for (;;) {
        int r = JS_ExecutePendingJob(s->rt, &jctx);
        if (r == 0) {
            break;
        }
        if (r < 0) {
            JSValue e = JS_GetException(jctx);
            *out = format_caught(jctx, e, out_len);
            JS_FreeValue(jctx, e);
            return 3;
        }
    }
    if (!s->has_result) {
        return 4;
    }
    JSPromiseStateEnum st = JS_PromiseState(s->ctx, s->result);
    if (st == JS_PROMISE_PENDING) {
        return 0;
    }
    if (st == JS_PROMISE_FULFILLED) {
        JSValue v = JS_PromiseResult(s->ctx, s->result);
        size_t len;
        const char *str = JS_ToCStringLen(s->ctx, &len, v);
        JS_FreeValue(s->ctx, v);
        if (!str) {
            JSValue e = JS_GetException(s->ctx);
            *out = format_caught(s->ctx, e, out_len);
            JS_FreeValue(s->ctx, e);
            return 2;
        }
        *out = dup_bytes(str, len, out_len);
        JS_FreeCString(s->ctx, str);
        return 1;
    }
    if (st == JS_PROMISE_REJECTED) {
        JSValue v = JS_PromiseResult(s->ctx, s->result);
        *out = format_caught(s->ctx, v, out_len);
        JS_FreeValue(s->ctx, v);
        return 2;
    }
    return 4;
}

// Resolve host call `id` with a frame (JSON text). A frame that does not fit
// becomes {ok:false,error:oversized}. The frame object has no prototype.
// Returns 0, or -1 for an unknown id.
int qjs_settle(void *p, int64_t id, const char *frame, size_t len, const char *oversized, size_t oversized_len) {
    qjs_shim *s = p;
    pending_call *pc = NULL;
    for (size_t i = 0; i < s->ncalls; i++) {
        if (s->calls[i].used && s->calls[i].id == id) {
            pc = &s->calls[i];
            break;
        }
    }
    if (!pc) {
        return -1;
    }
    char *src = dup_bytes(frame, len, NULL);
    JSValue v = JS_ParseJSON(s->ctx, src, len, "<host>");
    free(src);
    if (JS_IsException(v)) {
        JS_FreeValue(s->ctx, JS_GetException(s->ctx));
        v = JS_NewObjectProto(s->ctx, JS_NULL);
        JS_DefinePropertyValueStr(s->ctx, v, "ok", JS_NewBool(s->ctx, 0), JS_PROP_C_W_E);
        JS_DefinePropertyValueStr(s->ctx, v, "error", JS_NewStringLen(s->ctx, oversized, oversized_len), JS_PROP_C_W_E);
    } else if (JS_IsObject(v)) {
        JS_SetPrototype(s->ctx, v, JS_NULL);
    }
    JSValue r = JS_Call(s->ctx, pc->resolve, JS_UNDEFINED, 1, (JSValueConst *) &v);
    JS_FreeValue(s->ctx, r);
    JS_FreeValue(s->ctx, v);
    JS_FreeValue(s->ctx, pc->resolve);
    JS_FreeValue(s->ctx, pc->reject);
    pc->used = 0;
    return 0;
}

// Outstanding host calls.
int64_t qjs_pending_calls(void *p) {
    qjs_shim *s = p;
    int64_t n = 0;
    for (size_t i = 0; i < s->ncalls; i++) {
        n += s->calls[i].used;
    }
    return n;
}

// Take the oldest host call made since the last take: 1 with *id, *json
// (free with qjs_free_string) and *len set, or 0 when there is none.
int qjs_next_call(void *p, int64_t *id, char **json, size_t *len) {
    qjs_shim *s = p;
    out_call *c = s->out_head;
    if (!c) {
        return 0;
    }
    s->out_head = c->next;
    if (!s->out_head) {
        s->out_tail = NULL;
    }
    *id = c->id;
    *json = c->json;
    *len = c->len;
    free(c);
    return 1;
}
