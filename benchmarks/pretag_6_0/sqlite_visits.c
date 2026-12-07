/* Only linked into the diagnostic SQLite build. Timings use stock SQLite. */
#include "sqlite3.h"
#include <stdatomic.h>
#include <string.h>

static _Atomic int recording;
static _Atomic sqlite3_int64 doc_visits;
static _Atomic sqlite3_int64 all_visits;

static int profile(unsigned event, void *ctx, void *value, void *elapsed) {
    (void)ctx;
    (void)elapsed;
    if (event != SQLITE_TRACE_PROFILE) return 0;
    sqlite3_stmt *stmt = value;
    if (atomic_load(&recording)) {
        for (int i = 0; ; ++i) {
            sqlite3_int64 visits;
            const char *name;
            if (sqlite3_stmt_scanstatus_v2(stmt, i, SQLITE_SCANSTAT_NVISIT, 0, &visits))
                break;
            if (visits <= 0) continue;
            atomic_fetch_add(&all_visits, visits);
            if (sqlite3_stmt_scanstatus_v2(stmt, i, SQLITE_SCANSTAT_NAME, 0, &name) || !name)
                continue;
            if (!strcmp(name, "documents") || !strncmp(name, "sqlite_autoindex_documents_",
                         sizeof("sqlite_autoindex_documents_") - 1))
                atomic_fetch_add(&doc_visits, visits);
        }
    }
    sqlite3_stmt_scanstatus_reset(stmt);
    return 0;
}

static int enable_profile(sqlite3 *db, char **error, const sqlite3_api_routines *api) {
    (void)error;
    (void)api;
    return sqlite3_trace_v2(db, SQLITE_TRACE_PROFILE, profile, NULL);
}

int sqlite3_bench_install(void) {
    return sqlite3_auto_extension((void (*)(void))enable_profile);
}

void sqlite3_bench_begin(void) {
    atomic_store(&doc_visits, 0);
    atomic_store(&all_visits, 0);
    atomic_store(&recording, 1);
}

void sqlite3_bench_end(void) { atomic_store(&recording, 0); }
sqlite3_int64 sqlite3_bench_docs(void) { return atomic_load(&doc_visits); }
sqlite3_int64 sqlite3_bench_all(void) { return atomic_load(&all_visits); }
