/*  */
/*  Created by Kirill Ostrovnoy on 08.11.2026. */
/*  */
#include "dwen_global.h"

#include "pgstat.h"
#include "executor/spi.h"
#include "lib/stringinfo.h"
#include "tcop/tcopprot.h"
#include "utils/memutils.h"

/*  Когда объявление в dwen_global.c  - то каждый процесс, который вызывает запись в лог создает */
/*  и потом переиспользует свой экземпляр контектса */
static MemoryContext extra_memory_context_log = NULL;

void
dwen_log_event(uint8_t event_type, const char *log_message, uint32_t task_id, char error_code[const 5])
{
	MemoryContext work_context;
	StringInfoData query;
	int			ret;
	char		event_type_trace[] = "TRACE";
	char		event_type_info[] = "INFO";
	char		event_type_warning[] = "WARNING";
	char		event_type_error[] = "ERROR";
	char		event_type_sys_err[] = "SYS_ERR";
    char		event_type_sys_log[] = "SYS_LOG";
	char	   *event_type_text;
    bool        log_error;
    bool        engine_active_cur;

    LWLockAcquire(dwen_engine_state->lock, LW_SHARED);
    log_error = dwen_engine_state->error_log;
    LWLockRelease(dwen_engine_state->lock);

    if (extra_memory_context_log == NULL)
        extra_memory_context_log = AllocSetContextCreate(TopMemoryContext,
                                                         "DWEn engine worker log context",
                                                         ALLOCSET_DEFAULT_SIZES);
    MemoryContextReset(extra_memory_context_log);
    work_context = MemoryContextSwitchTo(extra_memory_context_log);
    if (!log_error)
    {
        switch (event_type)
        {
            case DWEN_LOG_TRACE:
                event_type_text = event_type_trace;
                break;

            case DWEN_LOG_INFO:
                event_type_text = event_type_info;
                break;

            case DWEN_LOG_WARNING:
                event_type_text = event_type_warning;
                break;

            case DWEN_LOG_ERROR:
                event_type_text = event_type_error;
                break;

            case DWEN_LOG_SYS_ERR:
                event_type_text = event_type_sys_err;
                break;

            case DWEN_LOG_SYS_LOG:
                event_type_text = event_type_sys_log;
        }

        initStringInfo(&query);
        appendStringInfo(&query, "INSERT INTO dwen.log (event_at, type, message, task_id, errcode) "
                         "VALUES (CLOCK_TIMESTAMP(), '%s', '%s', %d, '%s')", event_type_text, log_message, task_id,
                         error_code);



        SetCurrentStatementStartTimestamp();
        StartTransactionCommand();
        SPI_connect();
        PushActiveSnapshot(GetTransactionSnapshot());

        PG_TRY();
        {
            /* debug_query_string = query.data; */
            pgstat_report_activity(STATE_RUNNING, query.data);

            ret = SPI_exec(query.data, 0);
            if (ret < 0)
            {
                dwen_suspend_engine();
                ereport(LOG,
                        errmsg("DWEn.log>> ERROR SPI: SPI_execute return %d. Engine worker has been suspended.", ret)
                    );
            }

            SPI_finish();
            PopActiveSnapshot();
            CommitTransactionCommand();
            pgstat_report_activity(STATE_IDLE, NULL);
        }
        PG_CATCH();
        {
            MemoryContextSwitchTo(extra_memory_context_log);

            ErrorData  *error_data;

            error_data = CopyErrorData();

            FlushErrorState();
            LWLockReleaseAll();
            AbortCurrentTransaction();

            MemoryContextSwitchTo(extra_memory_context_log);

            //dwen_suspend_engine();
            LWLockAcquire(dwen_engine_state->lock, LW_EXCLUSIVE);
            dwen_engine_state->error_log = true;
            engine_active_cur = dwen_engine_state->engine_active;
            dwen_engine_state->engine_active = false;
            LWLockRelease(dwen_engine_state->lock);


            debug_query_string = query.data;
            ereport(LOG,
                    errcode(error_data->sqlerrcode),
                    errmsg("DWEn ERROR>> %s %s", unpack_sql_state(error_data->sqlerrcode), error_data->message));
            debug_query_string = NULL;

            // Если движок уже не активен - то это процедура запуска и там свой обработчик
            if (engine_active_cur)
            {
                ereport(LOG,
                        errmsg("DWEn ERROR>> Engine worker has been paused."),
                        errhint(
                                "After the cause is resolved, call procedure 'select dwen.dwen_resume_engine()' to resume the process."
                                ));
            }
            FreeErrorData(error_data);
            pgstat_report_activity(STATE_IDLE, NULL);
        }
        PG_END_TRY();


    }
    else
    {
        ereport(WARNING,
                errmsg("DWEn.log>>> Logging to dwen.log is disabled, but received log message for task %d",task_id)
                );
        ereport(WARNING,
                errmsg("DWEn.log>>> Log message: '%s", log_message)
                );
    }
    MemoryContextSwitchTo(work_context);
    MemoryContextReset(extra_memory_context_log);

}

void
dwen_suspend_engine()
{
	// LWLockAcquire(WorkersArr->lock, LW_EXCLUSIVE);
	// WorkersArr->EngineActive = false;
	// LWLockRelease(WorkersArr->lock);

    LWLockAcquire(dwen_engine_state->lock, LW_EXCLUSIVE);
    dwen_engine_state->engine_active = false;;
    LWLockRelease(dwen_engine_state->lock);
    //elog(LOG, "DWEn ENG >>> dwen_suspend_engine CALL");
}

bool
dwen_engine_is_active()
{
    bool ret;
    LWLockAcquire(dwen_engine_state->lock, LW_SHARED);
    ret = dwen_engine_state->engine_active;
    LWLockRelease(dwen_engine_state->lock);
    return ret;
}