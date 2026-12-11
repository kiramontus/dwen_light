//
// Created by Kirill Ostrovnoy on 15.10.2026.
//

#include "postgres.h"

/* These are always necessary for a bgworker */

#include "miscadmin.h"

#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "storage/latch.h"
/* these headers are used by this particular worker's code */
// #include "access/xact.h"
// #include "commands/dbcommands.h"
#include "executor/spi.h"
// #include "fmgr.h"
// #include "lib/stringinfo.h"
#include "storage/lwlock.h"
#include "pgstat.h"
#include "storage/ipc.h"
#include "storage/proc.h"
#include "storage/procnumber.h"
#include "storage/shmem.h"
#include "tcop/utility.h"
#include "utils/builtins.h"
#include "utils/wait_event.h"
// #include "utils/snapmgr.h"
#include "dwen_global.h"
#include "dwen_light.h"
#include "utils/memutils.h"

#include "postgres.h"
#include "fmgr.h"
#include "funcapi.h"
#include "miscadmin.h"
#include "utils/builtins.h"
#include "utils/tuplestore.h"


PG_MODULE_MAGIC;

// PG_FUNCTION_INFO_V1(get_engine_status_active);
// PG_FUNCTION_INFO_V1(set_engine_status_active);
PG_FUNCTION_INFO_V1(dwen_resume_engine);
PG_FUNCTION_INFO_V1(dwen_suspend_engine);
PG_FUNCTION_INFO_V1(dwen_terminate_task);


int	max_dwen_workers = 1;
int dwen_active_execution_workers_count = 1;
bool dwen_guc_timer_minute_active;
bool dwen_guc_timer_hour_active;
bool dwen_guc_timer_day_active;

char *dwen_database = NULL;
char *dwen_role = NULL;
char *dwen_guc_log_level = NULL;


DWEnWorkers *WorkersArr;
DWEnEngineStateType *dwen_engine_state;

// #define LOG_CONTEXT_LOCK_NAME  "log_context_lock"
// LWLock*      LogContextLWLock;

static void
dwen_shmem_request(void)
{
    Size mem_to_request = 0;

    if(prev_shmem_request_hook)
        prev_shmem_request_hook();

    mem_to_request = add_size(mem_to_request, MAXALIGN(sizeof(DWEnWorkers)));
    mem_to_request = add_size(mem_to_request, MAXALIGN(sizeof(DWEnEngineStateType)));

    RequestAddinShmemSpace(mem_to_request);
    RequestNamedLWLockTranche("DWEnWorkers", 1);
    RequestNamedLWLockTranche("DWEnEngineStateType", 1);
}

static void
dwen_shmem_startup(void)
{
    bool found;

    if(prev_shmem_startup_hook)
        prev_shmem_startup_hook();

    LWLockAcquire(AddinShmemInitLock, LW_EXCLUSIVE);

    WorkersArr = ShmemInitStruct("DWEnWorkers", sizeof(DWEnWorkers),
                                   &found);

    if(!found) {
        WorkersArr->lock = &(GetNamedLWLockTranche("DWEnWorkers"))->lock;
        // WorkersArr->EngineActive = true;
        for (int i=0;i<DWEN_MAX_WORKERS;i++)
        {
            // Сброс счетчика запусков
            WorkersArr->Workers[i].start_counter = 0;
            WorkersArr->Workers[i].WorkerStatus = DWEN_WORKER_STATUS_STOPPED;
        }
    }

    dwen_engine_state = ShmemInitStruct("DWEnEngineStateType", sizeof(DWEnEngineStateType),
                                   &found);
    if(!found) {
        dwen_engine_state->lock = &(GetNamedLWLockTranche("DWEnEngineStateType"))->lock;
        dwen_engine_state->timer_minute_previous = 0;
        dwen_engine_state->error_log = false;
        dwen_engine_state->error_task = false;
        dwen_engine_state->engine_active = false;
        dwen_engine_state->suspend_engine_flag = false;
        dwen_engine_state->resume_engine_flag = false;
    }

    LWLockRelease(AddinShmemInitLock);
    dwen_set_log_level_int_from_guc();
}

/*
 * Entrypoint of this module.
 *
 * We register more than one worker process here, to demonstrate how that can
 * be done.
 */
void _PG_init(void)
{
    BackgroundWorker eng_worker;

    if(!process_shared_preload_libraries_in_progress)
        elog(FATAL, "Please use shared_preload_librariesss");

    prev_shmem_request_hook = shmem_request_hook;
    shmem_request_hook = dwen_shmem_request;

    prev_shmem_startup_hook = shmem_startup_hook;
    shmem_startup_hook = dwen_shmem_startup;

    DefineCustomStringVariable("dwen.database",
                               "Database to connect to.",
                               NULL,
                               &dwen_database,
                               "undefined_database",
                               PGC_POSTMASTER,
                               0,
                               NULL, NULL, NULL);

    DefineCustomStringVariable("dwen.role",
                               "Role to connect with.",
                               NULL,
                               &dwen_role,
                               "undefined_role",
                               PGC_POSTMASTER,
                               0,
                               NULL, NULL, NULL);

    DefineCustomStringVariable("dwen.log_level",
                               "Log level: OFF, SYS_ERR, SYS_LOG, ERROR, WARNING, INFO, TRACE.",
                               NULL,
                               &dwen_guc_log_level,
                               "INFO",
                               PGC_SIGHUP,
                               0,
                               NULL, NULL, NULL);

    DefineCustomIntVariable("dwen.max_execution_workers",
                            "Maximum active DWEn workers (parallel task executing)",
                            NULL,
                            &max_dwen_workers,
                            1,
                            1,
                            DWEN_MAX_WORKERS,
                            PGC_SIGHUP, //// Подумать todo думать
                            0,
                            NULL,
                            NULL,
                            NULL);

    DefineCustomBoolVariable("dwen.timer_minute_active",
                             "Run the dwen.timer_minute procedure every minute",
                             NULL,
                             &dwen_guc_timer_minute_active,
                             false,
                             PGC_SIGHUP,
                             0,
                             NULL,
                             NULL,
                             NULL);

    DefineCustomBoolVariable("dwen.timer_hour_active",
                         "Run the dwen.timer_minute procedure every minute",
                         NULL,
                         &dwen_guc_timer_hour_active,
                         false,
                         PGC_SIGHUP,
                         0,
                         NULL,
                         NULL,
                         NULL);

    DefineCustomBoolVariable("dwen.timer_day_active",
                             "Run the dwen.timer_minute procedure every minute",
                             NULL,
                             &dwen_guc_timer_day_active,
                             false,
                             PGC_SIGHUP,
                             0,
                             NULL,
                             NULL,
                             NULL);

/*
 *     const char *name,
    const char *short_desc,
    const char *long_desc,
    bool *valueAddr,
    bool bootValue,
    GucContext context,
    int flags,
    GucBoolCheckHook check_hook,
    GucBoolAssignHook assign_hook,
    GucShowHook show_hook
 */
    dwen_active_execution_workers_count = max_dwen_workers;


    // elog(LOG, "DWEn _PG_init>>  max_dwen_workers = %d",max_dwen_workers);
    // ereport(NOTICE,
    //         (errmsg("DWEn _PG_init>>  max_dwen_workers = %d", max_dwen_workers)));
    /* get the configuration */

    /*
     * These GUCs are defined even if this library is not loaded with
     * shared_preload_libraries, for worker_spi_launch().

    DefineCustomIntVariable("worker_spi.naptime",
                                                    "Duration between each check
    (in seconds).", NULL, &worker_spi_naptime, 10, 1, INT_MAX, PGC_SIGHUP, 0,
                                                    NULL,
                                                    NULL,
                                                    NULL);


    */
    // Проверяем, что загрузка выполняется при старте сервера через
    // shared_preload_libraries

    ereport(WARNING,
            (errmsg("DWEn extension loaded")));
    elog(WARNING, "DWEn extension loaded");

    MarkGUCPrefixReserved("dwen");

    /* set up common data for all our workers */
    memset(&eng_worker, 0, sizeof(eng_worker));
    eng_worker.bgw_flags =
        BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;
    eng_worker.bgw_start_time = BgWorkerStart_RecoveryFinished;
    eng_worker.bgw_restart_time = BGW_NEVER_RESTART;
    sprintf(eng_worker.bgw_library_name, "dwen_light");
    sprintf(eng_worker.bgw_function_name, "dwen_worker_engine");
    eng_worker.bgw_notify_pid = 0;

    /*
     * Now fill in worker-specific data, and do the actual registrations.
     *
     * bgw_extra can optionally include a database OID, a role OID and a set
     * of flags.  This is left empty here to fallback to the related GUCs at
     * startup (0 for the bgworker flags).
     */

    snprintf(eng_worker.bgw_name, BGW_MAXLEN, "pg_dwen engine worker");
    snprintf(eng_worker.bgw_type, BGW_MAXLEN, "pg_dwen");
    eng_worker.bgw_main_arg = Int32GetDatum(0);

    RegisterBackgroundWorker(&eng_worker);
    //EngineActive = true;
}

Datum
dwen_suspend_engine(PG_FUNCTION_ARGS)
{
    bool cur_ea;
    LWLockAcquire(dwen_engine_state->lock, LW_EXCLUSIVE);
    cur_ea = dwen_engine_state->engine_active;
    if (cur_ea)
        dwen_engine_state->suspend_engine_flag = true;
    LWLockRelease(dwen_engine_state->lock);
    ///// Переделать на флаг, который обрабатывается воркером и нормально логируется, т.к. отсюда логирование не работает
    if (cur_ea) // Был активен
    {
        elog(LOG, "DWEN.ew>> Engine worker suspended");
        PG_RETURN_CSTRING("Engine worker suspended.");
    } // Уже приостановлен
    else
    {
        PG_RETURN_CSTRING("Engine worker already suspended.");
    }

}

Datum
dwen_resume_engine(PG_FUNCTION_ARGS)
{
    ProcNumber	pn;
    bool cur_ea;
    ///// Переделать на флаг, который обрабатывается воркером и нормально логируется, т.к. отсюда логирование не работает
    // todo Записать в dwen.log что была команда возобновить
    LWLockAcquire(dwen_engine_state->lock, LW_EXCLUSIVE);
    cur_ea = dwen_engine_state->engine_active;
    if (!cur_ea)
        dwen_engine_state->resume_engine_flag = true;
    LWLockRelease(dwen_engine_state->lock);

    if (cur_ea) // Уже активен
    {
        PG_RETURN_CSTRING("Engine already active");
    }
    else
    {
        PG_RETURN_CSTRING("Engine worker resumed, errors cleared");

    }
}

Datum
dwen_terminate_task(PG_FUNCTION_ARGS)
{
    int task_id = PG_GETARG_INT32(0);
    uint32_t worker_task_id;
    uint8_t task_status;
    bool task_founded = false;
    pid_t worker_pid;


    for (int w_ind = 0; w_ind < dwen_active_execution_workers_count; w_ind++)
    {
        LWLockAcquire(WorkersArr->lock, LW_SHARED);
        task_status = WorkersArr->Workers[w_ind].TaskStatus;
        worker_task_id = WorkersArr->Workers[w_ind].TaskId;
        worker_pid = WorkersArr->Workers[w_ind].pid;
        LWLockRelease(WorkersArr->lock);

        if (task_status == DWEN_WORKER_TASK_STATUS_EXECUTION
            && worker_task_id == task_id)
        {
            task_founded = true;
            if (kill(worker_pid, SIGINT) == 0)
            {
                elog(LOG, "DWEn.ew>> Termination task %d, SIGINT sent to PID %d",task_id, worker_pid);
            }
            break;
        }

    }
    if (task_founded)
        PG_RETURN_CSTRING("Task termination initiated");
    else
        PG_RETURN_CSTRING("Task not found on execution workers");
}