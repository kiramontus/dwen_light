//
// Created by creator on 24.10.2026.
//

#include "dwen_engine.h"
#include "dwen_global.h"
//#include <string.h>
#include <time.h>
#include "postgres.h"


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
#include "commands/dbcommands.h"
#include "utils/memutils.h"

PGDLLEXPORT pg_noreturn void dwen_worker_engine(Datum main_arg);

#define DWEN_TASK_STATUS_READY 0
#define DWEN_TASK_STATUS_RUN 1
#define DWEN_TASK_STATUS_DONE 2
#define DWEN_TASK_STATUS_ERROR 3
//#define DWEN_TASK_STATUS_WARNING 4
#define DWEN_TASK_STATUS_CANCELED 5
#define DWEN_TASK_STATUS_TIMEOUT 6

static MemoryContext  extra_memory_context_engine = NULL;
static StringInfoData query;
static volatile sig_atomic_t dwen_worker_engine_sigterm;
static StringInfoData log_message;

static void set_task_status(uint32_t task_id, uint8_t task_status);
static void launch_executor_worker(int index);
static bool dwen_startup_active();
static void dwen_terminate_executor_workers(bool update_task_status_to_ready);
static void execute_timer_procedure(uint8_t timer_proc_type);

static void dwen_worker_engine_sigterm_handler(SIGNAL_ARGS)
{
    int save_errno = errno;

    dwen_worker_engine_sigterm = true;
    SetLatch(MyLatch);

    errno = save_errno;
}

void dwen_worker_engine(Datum main_arg)
{
    char*          p;
    bits32         flags = 0;

    uint8_t  worker_status;
    uint8_t  worker_task_status;
    int32_t worker_task_id;
    int32_t worker_timeout_treshhold;
    int32_t worker_timeout_counter;
    uint8_t error_log;
    ProcNumber PN;
    bool       check_ready_task;
    StringInfoData query_eng;


    initStringInfo(&query_eng);
    initStringInfo(&query);
    initStringInfo(&log_message);

    // для запуска динамического процесса
    BackgroundWorker        worker;
    BackgroundWorkerHandle *worker_handle;
    BgwHandleStatus         status;
    pid_t                   pid;
    // Size                    ndim;
    BackgroundWorkerHandle* handle;
    //


    /* Establish signal handlers before unblocking signals. */
    pqsignal(SIGHUP, SignalHandlerForConfigReload);
    pqsignal(SIGTERM, dwen_worker_engine_sigterm_handler);

    // Сбрасываем флаг завершения воркера SIGTERM
    dwen_worker_engine_sigterm = false;

    /* We're now ready to receive signals */
    BackgroundWorkerUnblockSignals();
    elog(LOG, "DWEn.ew>> DataWarehouse Engine initialization");
    elog(LOG, "DWEn.ew>> Engine worker started with PID %d", MyProcPid);
    elog(LOG, "DWEn.ew>> Connection to database [dwen.database]: %s with role [dwen.role]: %s",
         dwen_database,
         dwen_role);

    // В случае ошибок в dwen_database/dwen_role Поток падает в ошибку и в логе это видно:
    BackgroundWorkerInitializeConnection(dwen_database, dwen_role, flags);

    resetStringInfo(&log_message);
    appendStringInfo(&log_message,
    "DataWarehouse engine startup: connected to database %s with role %s",
         dwen_database,
         dwen_role
         );
    dwen_log_event(DWEN_LOG_SYS_LOG, log_message.data, 0, "00000");

    LWLockAcquire(dwen_engine_state->lock, LW_SHARED);
    error_log = dwen_engine_state->error_log;
    LWLockRelease(dwen_engine_state->lock);

    // При запуске возникла ошибка записи в лог - сразу выходим
    if (error_log)
    {
        LWLockAcquire(dwen_engine_state->lock, LW_EXCLUSIVE);
        dwen_engine_state->engine_terminated = true;
        dwen_engine_state->engine_active = false;
        LWLockRelease(dwen_engine_state->lock);

        ereport(ERROR,
                errmsg("DWEn.ew>> DataWarehouse engine startup error: failed to insert into dwen.log table"));
    }

    resetStringInfo(&log_message);
    appendStringInfo(&log_message,
            "Execution workers to run: %d",
            max_dwen_workers
             );

    elog(LOG, "DWEn.ew>> %s", log_message.data);
    dwen_log_event(DWEN_LOG_SYS_LOG, log_message.data, 0, "00000");

    WorkersArr->EngineProcNumber = MyProcNumber;

    // Запуск исполнительных процессов
    for (int ew_ind = 0; ew_ind < dwen_active_execution_workers_count; ew_ind++)
    {
        launch_executor_worker(ew_ind);
    }

    resetStringInfo(&log_message);
    appendStringInfo(&log_message, "DataWarehouse engine worker initialized");
    elog(LOG, "DWEn.ew>> %s", log_message.data);
    dwen_log_event(DWEN_LOG_SYS_LOG, log_message.data, 0, "00000");

    // Если процедура startup вернула false - запускаемся в режиме ожидания
    if (!dwen_startup_active())
    {
        LWLockAcquire(dwen_engine_state->lock , LW_EXCLUSIVE);
        dwen_engine_state->engine_active = false;
        LWLockRelease(dwen_engine_state->lock );

        resetStringInfo(&log_message);
        appendStringInfo(&log_message, "DataWarehouse engine worker started in suspended mode (procedure dwen.startup set p_suspend_engine to true)");
        elog(WARNING, "DWEn.ew>> %s", log_message.data);
        dwen_log_event(DWEN_LOG_SYS_ERR, log_message.data, 0, "00000");
    }
    time_t now = time(NULL);
    struct tm *local = localtime(&now);
    LWLockAcquire(dwen_engine_state->lock, LW_EXCLUSIVE);
    dwen_engine_state->timer_minute_previous = local->tm_min;
    dwen_engine_state->timer_hour_previous = local->tm_hour;
    dwen_engine_state->timer_minute_tick = false;
    dwen_engine_state->timer_hour_tick = false;
    dwen_engine_state->engine_active = true;
    dwen_engine_state->pid = MyProcPid;
    dwen_engine_state->engine_terminated = false;
    LWLockRelease(dwen_engine_state->lock);
    /*
     * Main loop: do this until SIGTERM is received and processed by
     * ProcessInterrupts.
     */
    for
    (;;)
    {
        int ret;
        int wl_ret;
      //  pid_t pid;


        /* First time, allocate or get the custom wait event */
        if (dwen_engine_wait_event_main == 0)
           dwen_engine_wait_event_main = WaitEventExtensionNew("DWFEngineMain");

        wl_ret = WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
                           5000L, dwen_engine_wait_event_main);
        ResetLatch(MyLatch);

        // Не вызвана команда заврешения процесса управляющего воркера
        if (!dwen_worker_engine_sigterm)
        {
            CHECK_FOR_INTERRUPTS();

            if (ConfigReloadPending)
            {
                ConfigReloadPending = false;
                ProcessConfigFile(PGC_SIGHUP);

                // Изменить базу и пользователя под которым подключаестся основной поток можно только при перезапуске сервера
                // Для подтверждения возможности смены БД "на лету" нужен эксперимент а пока делаем это невозможным

                // Изменить количество потоков "на лету" без перезапуска сервера вполне возможно
                // Может понадобиться для экспериментов под нагрузкой без необходимости перезапуска
                // Реализовать отдельной фичей
                //  Обновляем значение INT-переменной со уровнем лога
                dwen_set_log_level_int_from_guc();
            }
            bool suspend_flag;
            bool resume_flag;
            bool engine_active;

            // Управление режимом работы управляющего потока
            suspend_flag = false;
            resume_flag = false;

            LWLockAcquire(dwen_engine_state->lock, LW_EXCLUSIVE);

            if (dwen_engine_state->engine_active // Движок активен
                && dwen_engine_state->suspend_engine_flag) // Поставлен флаг приостановки
            {
                dwen_engine_state->engine_active = false; // Приостанавливаем движое
                dwen_engine_state->suspend_engine_flag = false; // Сбрасываем флаг
                suspend_flag = true;
            }

            if (!dwen_engine_state->engine_active // Движок приостановлен
                && dwen_engine_state->resume_engine_flag) // Поставлен флаг возобновления
            {
                dwen_engine_state->engine_active = true;
                dwen_engine_state->engine_terminated = false;
                dwen_engine_state->error_log = false;
                dwen_engine_state->error_task = false;
                dwen_engine_state->error_update_status = false;
                dwen_engine_state->resume_engine_flag = false; // Сбрасываем флаг
                resume_flag = true;
            }
            engine_active = dwen_engine_state->engine_active;

            LWLockRelease(dwen_engine_state->lock);

            if (resume_flag)
            {
                ereport(WARNING,
                        errmsg("DWEn.ew>> Execution worker resumed manually")
                        );
                // resetStringInfo(&log_message);
                // appendStringInfo(&log_message, "Execution worker [%02d] got SIGTERM. Task status returned to READY", w_ind);
                dwen_log_event(DWEN_LOG_SYS_LOG, "Execution worker resumed manually", 0,"00000"); /// 000000 ???
            }
            else if (suspend_flag)
            {
                ereport(WARNING,
                        errmsg("DWEn.ew>> Execution worker suspended manually")
                        );
                // resetStringInfo(&log_message);
                // appendStringInfo(&log_message, "Execution worker [%02d] got SIGTERM. Task status returned to READY", w_ind);
                dwen_log_event(DWEN_LOG_SYS_LOG, "Execution worker suspended manually", 0,"00000"); /// 000000 ???
            }

            // Проверяем таймер и если минута сменилась - выставляем флаг щелчка таймеров в исполниетных потоках
            now = time(NULL);
            local = localtime(&now);

            LWLockAcquire(dwen_engine_state->lock, LW_EXCLUSIVE);
            if (dwen_engine_state->timer_minute_previous != local->tm_min)
            {
                dwen_engine_state->timer_minute_previous = local->tm_min;
                dwen_engine_state->timer_minute_tick = true;
            }
            if (dwen_engine_state->timer_hour_previous != local->tm_hour)
            {
                dwen_engine_state->timer_hour_previous = local->tm_hour;
                dwen_engine_state->timer_hour_tick = true;
            }

            LWLockRelease(dwen_engine_state->lock);

            if (engine_active)
            {
                // Запускаем тикающие процедуры
                if (dwen_engine_state->timer_minute_tick == true
                    && dwen_guc_timer_minute_active == true) // щелкнул минутный таймер
                        execute_timer_procedure(DWEN_TIMER_PROC_MINUTE);

                if (dwen_engine_state->timer_hour_tick == true
                    && dwen_guc_timer_hour_active == true) // щелкнул часовой таймер
                        execute_timer_procedure(DWEN_TIMER_PROC_HOUR);

                if (dwen_engine_state->timer_hour_tick == true
                    && dwen_engine_state->timer_hour_previous == 0
                    && dwen_guc_timer_day_active == true) // щелкнул часовой таймер и перешли через 00:00
                        execute_timer_procedure(DWEN_TIMER_PROC_DAY);
            }
            // Для будущей версии: Вызов процедуры обновления условий запуска по времени будет выполняться отсюда

            // Сбрасываю флаг наличия задач в очереди
            check_ready_task = true;

            // Прочесываем пул исполнительных процессов
            for (int w_ind = 0; w_ind < dwen_active_execution_workers_count; w_ind++)
            {
                // Получаем актуальную информацию по потоку
                LWLockAcquire(WorkersArr->lock, LW_SHARED);
                worker_status = WorkersArr->Workers[w_ind].WorkerStatus;
                worker_task_status = WorkersArr->Workers[w_ind].TaskStatus;
                worker_task_id = WorkersArr->Workers[w_ind].TaskId;
                worker_timeout_treshhold = WorkersArr->Workers[w_ind].TimeoutTreshhold;
                worker_timeout_counter = WorkersArr->Workers[w_ind].TimeoutTimer;
                worker_handle = WorkersArr->Workers[w_ind].pg_BackgroundWorkerHandle;
                LWLockRelease(WorkersArr->lock);

                //elog(LOG, "DWEn.ew>> W[%02d] WS = %d, TS = %d",w_ind,WorkerCurrentStatus,TaskCurrentStatus);

                /* Проверка состояния исполнительного процесса */
                status = GetBackgroundWorkerPid(worker_handle, &pid);
                // Если воркера убили через SIGTERM - то статусы воркера и задач остаются как при запуске
                if (status == BGWH_STOPPED &&
                    worker_status != DWEN_WORKER_STATUS_STOPPED)
                {
                    if (!(worker_task_status == DWEN_WORKER_TASK_STATUS_UNDEFINED ||
                        worker_task_status == DWEN_WORKER_TASK_STATUS_WAIT))
                    {
                        set_task_status(worker_task_id,DWEN_TASK_STATUS_READY); /* Сбрасываем статус задачи */

                        ereport(WARNING,
                                errmsg("DWEn.ew>> Execution worker [%02d] got SIGTERM. Task %d status returned to READY",w_ind, worker_task_id)
                                );

                        resetStringInfo(&log_message);
                        appendStringInfo(&log_message, "Execution worker [%02d] got SIGTERM. Task status returned to READY", w_ind);
                        dwen_log_event(DWEN_LOG_SYS_ERR, log_message.data, worker_task_id,"00000"); /// 000000 ???
                    }
                    LWLockAcquire(WorkersArr->lock, LW_SHARED);
                    WorkersArr->Workers[w_ind].WorkerStatus = worker_status= DWEN_WORKER_STATUS_STOPPED;
                    WorkersArr->Workers[w_ind].TaskStatus = worker_task_status = DWEN_WORKER_TASK_STATUS_UNDEFINED;
                    LWLockRelease(WorkersArr->lock);
                }

                // Обрабатываем финальные статусы / FIN
                if (worker_status == DWEN_WORKER_STATUS_ACTIVE)// с потоком все хорошо - обрабатываем
                {
                    // Если поток обработал задачу
                    if (worker_task_status == DWEN_WORKER_TASK_STATUS_DONE
                        || worker_task_status == DWEN_WORKER_TASK_STATUS_ERROR)
                    {
                        if (worker_task_status == DWEN_WORKER_TASK_STATUS_DONE)
                        {
                            set_task_status(worker_task_id,DWEN_TASK_STATUS_DONE);
                            dwen_log_event(DWEN_LOG_INFO, "Task done", worker_task_id, "00000");
                        }
                        else if (worker_task_status == DWEN_WORKER_TASK_STATUS_ERROR)
                        {
                            set_task_status(worker_task_id,DWEN_TASK_STATUS_ERROR);
                            dwen_log_event(DWEN_LOG_ERROR, "Task failed", worker_task_id, "00000");
                        }
                        worker_task_status = DWEN_WORKER_TASK_STATUS_WAIT;
                        LWLockAcquire(WorkersArr->lock, LW_EXCLUSIVE);
                        WorkersArr->Workers[w_ind].TaskId = 0;
                        WorkersArr->Workers[w_ind].TaskStatus = worker_task_status;
                        LWLockRelease(WorkersArr->lock);
                        check_ready_task = true;
                    }
                    else if (worker_task_status == DWEN_WORKER_TASK_STATUS_CANCELED)
                    {
                            // Прерывание по таймеру
                        if (worker_timeout_treshhold > 0 // для задачи установлен таймаут
                        && worker_timeout_counter > worker_timeout_treshhold) // таймер выщелкал
                        {
                            set_task_status(worker_task_id,DWEN_TASK_STATUS_TIMEOUT);
                            dwen_log_event(DWEN_LOG_WARNING, "Task canceled: status set to TIMEOUT", worker_task_id,"00000");
                        }
                        else // Ручное прерывание
                        {
                            set_task_status(worker_task_id,DWEN_TASK_STATUS_CANCELED);
                            dwen_log_event(DWEN_LOG_WARNING, "Task canceled: status set to CANCELED", worker_task_id,"00000");
                        }

                        worker_task_status = DWEN_WORKER_TASK_STATUS_WAIT;

                        LWLockAcquire(WorkersArr->lock, LW_EXCLUSIVE);
                        WorkersArr->Workers[w_ind].TaskId = 0;
                        WorkersArr->Workers[w_ind].TaskStatus = worker_task_status;
                        WorkersArr->Workers[w_ind].TimeoutTimer = 0;
                        WorkersArr->Workers[w_ind].TimeoutTreshhold = 0;
                        LWLockRelease(WorkersArr->lock);
                    }
                    else if (worker_task_status == DWEN_WORKER_TASK_STATUS_EXECUTION // поток выполняется
                        && dwen_engine_state->timer_minute_tick == true // щелкнул таймер
                        && worker_timeout_treshhold > 0) // и для задачи установлен таймаут
                    {
                        bool task_timeout = false;
                        pid_t worker_pid;

                        LWLockAcquire(WorkersArr->lock, LW_EXCLUSIVE);
                        WorkersArr->Workers[w_ind].TimeoutTimer = WorkersArr->Workers[w_ind].TimeoutTimer +1;
                        if (WorkersArr->Workers[w_ind].TimeoutTimer > WorkersArr->Workers[w_ind].TimeoutTreshhold)
                        {
                            task_timeout = true;
                            worker_pid = WorkersArr->Workers[w_ind].pid;
                        }
                        LWLockRelease(WorkersArr->lock);

                        if (task_timeout)
                        {
                            if (kill(worker_pid, SIGINT) == 0)
                            {
                                ereport(WARNING,
                                        errmsg("DWEn.ew>> Execution worker [%02d] task %d timeout, SIGINT sent to PID %d", w_ind, worker_task_id, worker_pid)
                                        );

                              //  dwen_log_event(DWEN_LOG_WARNING, "Task timeout", worker_task_id,"00000"); /// 000000 ???
                            }
                        }
                    }
                }
                else if (worker_status == DWEN_WORKER_STATUS_ERROR_SPI)
                {
                    // Задачу возвращаем в статус готовности к выполнению, т.к. она точно не выполнилась
                    set_task_status(worker_task_id,DWEN_TASK_STATUS_READY);
                    dwen_log_event(DWEN_LOG_WARNING, "Task canceled: status reverted to READY", worker_task_id,"00000"); //// 00000 ???
                 //   BackgroundWorkerHandle *handle;
                 //   pid_t pid;
                    uint8_t rc;
                    LWLockAcquire(WorkersArr->lock, LW_EXCLUSIVE);
                    handle = WorkersArr->Workers[w_ind].pg_BackgroundWorkerHandle;
                    pid = WorkersArr->Workers[w_ind].pid;
                    rc = WorkersArr->Workers[w_ind].start_counter;
                    LWLockRelease(WorkersArr->lock);

                    TerminateBackgroundWorker(handle);
                    WaitForBackgroundWorkerShutdown(handle);

                    LWLockAcquire(WorkersArr->lock, LW_EXCLUSIVE);
                    WorkersArr->Workers[w_ind].WorkerStatus = worker_status = DWEN_WORKER_STATUS_STOPPED;
                    //todo WorkersArr->Workers[w_ind].TaskStatus = DWEN_WORKER_TASK_STATUS_WAIT; // Статус задачи сбрасываем ?????
                    WorkersArr->Workers[w_ind].TaskId = 0; // ID задачи сбрасываем
                    LWLockRelease(WorkersArr->lock);
                }
                else if (worker_status == DWEN_WORKER_STATUS_ERROR_DBO) ////
                {
                    dwen_int_suspend_engine(); ////

                    set_task_status(worker_task_id,DWEN_TASK_STATUS_READY);
                    dwen_log_event(DWEN_LOG_WARNING, "Task canceled: status reverted to READY", worker_task_id,"00000"); //// 00000 ???

                    LWLockAcquire(WorkersArr->lock, LW_EXCLUSIVE);
                    WorkersArr->Workers[w_ind].WorkerStatus = worker_status = DWEN_WORKER_STATUS_ACTIVE; // Статус воркера возвращаем в активное состояние
                    WorkersArr->Workers[w_ind].TaskStatus = DWEN_WORKER_TASK_STATUS_WAIT; // Статус задачи сбрасываем
                    WorkersArr->Workers[w_ind].TaskId = 0; // ID задачи сбрасываем
                    LWLockRelease(WorkersArr->lock);

                    ereport(LOG,
                            errmsg("DWEn.ew>> ERROR Engine worker has been suspended"),
                            errhint(
                                "After the cause is resolved, call procedure 'select dwen.dwen_resume_engine();' to resume the process"
                            ));

                    dwen_log_event(DWEN_LOG_SYS_ERR, "Engine worker has been suspended", 0,"00000"); /// 000000 ???
                }

                if (dwen_engine_is_active()) // Если движок активен
                {   // Поток готов к обработке новой задачи
                    if ( worker_status == DWEN_WORKER_STATUS_ACTIVE
                        && worker_task_status == DWEN_WORKER_TASK_STATUS_WAIT
                        && check_ready_task)
                    {
                        if (assign_next_task_to_worker(w_ind)) // Нашлась задача, готовая к заупску
                        {
                            // Будим исполнительный процесс
                            LWLockAcquire(WorkersArr->lock, LW_SHARED);
                            PN = WorkersArr->Workers[w_ind].WorkerProcNumber;
                            LWLockRelease(WorkersArr->lock);
                            SetLatch(&GetPGProcByNumber(PN)->procLatch);
                        }
                        else // Нет задач, готовых к заупску
                        {
                            // Сброс флага наличия в очереди задач, готовых к запуску
                            check_ready_task = false;
                            // elog(LOG, "DWEn.ew>> DEBUG no tasks in READY status"); // DBG
                            // dwen_log_event(DWEN_LOG_TRACE, "No tasks in READY status", 0,"00000");
                        }
                    }
                    // Воркер остановлен
                    else if (worker_status == DWEN_WORKER_STATUS_STOPPED)
                    {
                        uint8_t rc;
                        LWLockAcquire(WorkersArr->lock, LW_SHARED);
                        rc = WorkersArr->Workers[w_ind].start_counter;
                        LWLockRelease(WorkersArr->lock);

                        if (rc < 2) // Одна попытка перезапуска
                        {
                            ereport(LOG,
                                    errmsg("DWEn.ew>> Restarting execution worker [%02d] with current PID %d",w_ind, pid)
                                    );

                            resetStringInfo(&log_message);
                            appendStringInfo(&log_message, "Restarting execution worker [%02d] with current PID %d",w_ind, pid);
                            dwen_log_event(DWEN_LOG_SYS_LOG, log_message.data, 0,"00000");

                            launch_executor_worker(w_ind);
                        }
                        else // Если повтороно воркер уходит в ошибку - то не перзапускаем его
                        {
                            LWLockAcquire(WorkersArr->lock, LW_EXCLUSIVE);
                            WorkersArr->Workers[w_ind].WorkerStatus = worker_status = DWEN_WORKER_STATUS_UNDEFINED;
                            LWLockRelease(WorkersArr->lock);

                            ereport(LOG,
                                    errmsg("DWEn.ew>> Error persisted after restarting execution worker [%02d]. Worker with PID %d was shut down",w_ind, pid)
                                    );

                            resetStringInfo(&log_message);
                            appendStringInfo(&log_message, "Error persisted after restarting execution worker [%02d]. Worker with PID %d was shut down",w_ind, pid);
                            dwen_log_event(DWEN_LOG_SYS_LOG, log_message.data, 0,"00000");
                        }
                    }
                }
                // else // Engine suspended
                // {
                //     elog(LOG, "DWEn.ew>> DataWarehouse engine suspended"); // DBG
                //     dwen_log_event(DWEN_LOG_TRACE, "DataWarehouse engine suspended", 0,"00000");   //// 00000 ?
                // }
            }

            dwen_engine_state->timer_minute_tick = false; // Сброс флага минутного таймера
            dwen_engine_state->timer_hour_tick = false; // Сброс флага часового таймера
        }
        else // Вызвана команда заврешения процесса управляющего воркера  / dwen_worker_engine_sigterm = true
        {
            ereport(WARNING, (errmsg("DWEn.ew>> Engine worker got SIGTERM. Shutting down executor workers")));
            dwen_log_event(DWEN_LOG_SYS_LOG, "Engine worker got SIGTERM. Shutting down executor workers", 0,"00000");   //// 00000 ?

            // Завершаем все исполнительные процессы
            dwen_terminate_executor_workers(true);

            ereport(LOG, (errmsg("DWEn.ew>> All workers terminated, exiting cleanly."),
                        errhint("Restart the PostgreSQL server to run the DataWarehouse engine again.")));

            dwen_log_event(DWEN_LOG_SYS_LOG, "All execution workers terminated, exiting cleanly", 0,"00000");   //// 00000 ?
            proc_exit(0);
        }
    }

    /* Not reachable */
}

static const char* query_get_next_task_id =
    "merge into dwen.task  trg "
    "using (select id, timeout_minutes from dwen.task where status = 'READY' order by id limit 1) src "
    "    on trg.id = src.id "
    "    when matched then update set status = 'RUN', started_at = CLOCK_TIMESTAMP() "
    "returning trg.id, src.timeout_minutes";

bool assign_next_task_to_worker(int worker_index)
{
    int32 next_task_id = 0;
    int32 timeout_minutes;
    MemoryContext work_context;
    bool is_error_dbo = false;
    bool is_error_spi = false;
    bool new_task_found = false;
    int  ret;
    bool        task_error;


    LWLockAcquire(dwen_engine_state->lock, LW_SHARED);
    task_error = dwen_engine_state->error_task;
    LWLockRelease(dwen_engine_state->lock);

    if (!task_error)
    {
        if (extra_memory_context_engine == NULL)
            extra_memory_context_engine = AllocSetContextCreate(TopMemoryContext,
                                                                "DWEn engine worker context",
                                                                ALLOCSET_DEFAULT_SIZES);

        MemoryContextReset(extra_memory_context_engine);
        work_context = MemoryContextSwitchTo(extra_memory_context_engine);

        SetCurrentStatementStartTimestamp();
        StartTransactionCommand();
        SPI_connect();
        PushActiveSnapshot(GetTransactionSnapshot());
        pgstat_report_activity(STATE_RUNNING, query_get_next_task_id);

        PG_TRY();
        {
            ret = SPI_exec(query_get_next_task_id, 0);
            if (ret >0 ) // Нет ошибки SPI
            {
                if (SPI_processed  == 1) // Вернулась одна запись - query_get_next_task_id вернул значение
                {
                    if (SPI_gettypeid(SPI_tuptable->tupdesc, 1) == INT4OID
                        && SPI_gettypeid(SPI_tuptable->tupdesc, 2) == INT4OID) // тип возвращенного результата -  INT
                    {
                        bool  is_null;
                        next_task_id = DatumGetInt32(SPI_getbinval(SPI_tuptable->vals[0],
                                           SPI_tuptable->tupdesc, 1, &is_null));
                        if (!is_null)
                        {
                            timeout_minutes = DatumGetInt32(SPI_getbinval(SPI_tuptable->vals[0],
                                                          SPI_tuptable->tupdesc, 2, &is_null));
                            if (!is_null)
                            {
                                LWLockAcquire(WorkersArr->lock, LW_EXCLUSIVE);
                                WorkersArr->Workers[worker_index].TaskId = next_task_id;
                                WorkersArr->Workers[worker_index].TaskStatus = DWEN_WORKER_TASK_STATUS_NEW;
                                WorkersArr->Workers[worker_index].TimeoutTimer = 0;
                                WorkersArr->Workers[worker_index].TimeoutTreshhold = timeout_minutes;
                                LWLockRelease(WorkersArr->lock);
                                new_task_found = true;
                                //elog(LOG, "DWEn.ew>> NewTask  %d assigned to Worker %d",next_task_id,worker_index);// DBG
                            }
                            else // Если запрос вернул строку, но там null - это ошибка на стороне БД
                                is_error_dbo = true;
                        }
                        else // Если запрос вернул строку, но там null - это ошибка на стороне БД
                            is_error_dbo = true;
                    }
                    else
                        is_error_dbo = true;
                }
                else if (SPI_processed  == 0) // нет задач для запуска
                    new_task_found = false;
                else // query_get_next_task_id вернула больше одной строки
                    is_error_dbo = true;
            }
            else //  Ошибка SPI
            {
                is_error_spi = true;
            }

            SPI_finish();
            PopActiveSnapshot();

            if (!is_error_spi && !is_error_dbo)
            {
                CommitTransactionCommand();
            }
            else
            {
                AbortCurrentTransaction();
                debug_query_string = query_get_next_task_id;
                dwen_int_suspend_engine();
                if (is_error_spi)
                {
                    ereport(LOG,
                            errmsg("DWEn.en>> ERROR: Unexpected error: engine worker SPI_execute returned %d, engine worker suspended", ret),
                            errhint("Try restarting PostgreSQL")
                            );

                    // todo Добавить внутреннй тип ошибки в лог DWEN и передавать ее туда
                    resetStringInfo(&log_message);
                    appendStringInfo(&log_message, "Unexpected error: engine worker SPI_execute returned %d", ret);
                    dwen_log_event(DWEN_LOG_SYS_ERR, log_message.data, 0,"00000"); //// 00000?
                    dwen_log_event(DWEN_LOG_SYS_ERR, "Try restarting PostgreSQL", 0,"00000"); /// 000000 ???
                }
                else if (is_error_dbo)
                {
                    ereport(LOG,
                            errmsg("DWEn.en>> ERROR Table 'dwen.task' was modified incorrectly, engine worker has been suspended"),
                            errhint("After the cause is resolved, call procedure 'select dwen.dwen_resume_engine()' to resume the process")
                            );
                    dwen_log_event(DWEN_LOG_SYS_ERR, "Table dwen.task was modified incorrectly", 0,"00000"); /// 000000 ???
                }
                debug_query_string = NULL;
                dwen_log_event(DWEN_LOG_SYS_ERR, "Engine worker suspended", 0,"00000"); /// 000000 ???
            }
        }
        PG_CATCH();
        {
            ErrorData* error_data;

            MemoryContextSwitchTo(extra_memory_context_engine);

            error_data = CopyErrorData();

            FlushErrorState();
            LWLockReleaseAll();
            AbortCurrentTransaction();
            MemoryContextSwitchTo(extra_memory_context_engine);
            debug_query_string = query_get_next_task_id;
            ereport(WARNING,
                    errcode(error_data->sqlerrcode),
                    errmsg("DWEn.ew>> MERGE into dwen.task raised an ERROR: %s %s", unpack_sql_state(error_data->sqlerrcode), error_data->message));
            debug_query_string = NULL;
            ereport(WARNING,
                    errmsg("DWEn.ew>> Engine worker suspended"),
                    errhint(
                        "After the cause is resolved, call procedure 'select dwen.dwen_resume_engine()' to resume the process."
                    ));

            resetStringInfo(&log_message);
            appendStringInfo(&log_message, "MERGE into dwen.task raised an error: %s", error_data->message);
	        dwen_log_event(DWEN_LOG_SYS_ERR, log_message.data, 0,unpack_sql_state(error_data->sqlerrcode));
            dwen_log_event(DWEN_LOG_SYS_ERR, "Engine worker suspended", 0,"00000"); /// 000000 ???
            FreeErrorData(error_data);

            //dwen_int_suspend_engine();
            LWLockAcquire(dwen_engine_state->lock, LW_EXCLUSIVE);
            dwen_engine_state->error_task = true;
            dwen_engine_state->engine_active = false;
            LWLockRelease(dwen_engine_state->lock);
        }
        PG_END_TRY();
        MemoryContextSwitchTo(work_context);
        MemoryContextReset(extra_memory_context_engine);

        pgstat_report_activity(STATE_IDLE, NULL);
        debug_query_string = NULL;
    }
    return new_task_found;
}

static const char task_status_ready_txt[] = "READY";
static const char task_status_run_txt[] = "RUN";
static const char task_status_done_txt[] = "DONE";
static const char task_status_error_txt[] = "ERROR";
//static const char task_status_warning_txt[] = "WARNING";
static const char task_status_timeout_txt[] = "TIMEOUT";
static const char task_status_canceled_txt[] = "CANCELED";

static void set_task_status(uint32_t task_id, uint8_t task_status)
{
    const char* new_status_txt;

    int ret;
    int tud = 0;
    bool spi_err = false;

    switch (task_status)
    {
        case DWEN_TASK_STATUS_READY:
            new_status_txt = task_status_ready_txt;
            break;

        case DWEN_TASK_STATUS_RUN:
            new_status_txt = task_status_run_txt;
            break;

        case DWEN_TASK_STATUS_DONE:
            new_status_txt = task_status_done_txt;
            break;

        case DWEN_TASK_STATUS_ERROR:
            new_status_txt = task_status_error_txt;
            break;

        case DWEN_TASK_STATUS_TIMEOUT:
            new_status_txt = task_status_timeout_txt;
            break;
        case DWEN_TASK_STATUS_CANCELED:
            new_status_txt = task_status_canceled_txt;
            break;
    }

    resetStringInfo(&query);
    if (task_status == DWEN_TASK_STATUS_RUN)
        appendStringInfo(&query,
                 "update dwen.task set status = '%s', started_at = clock_timestamp() where id = %d",
                 new_status_txt,
                 task_id
                 );
    else if (task_status == DWEN_TASK_STATUS_DONE
        || task_status == DWEN_TASK_STATUS_ERROR
        || task_status == DWEN_TASK_STATUS_CANCELED
        || task_status == DWEN_TASK_STATUS_TIMEOUT)
        appendStringInfo(&query,
                 "update dwen.task set status = '%s', finished_at = clock_timestamp() where id = %d",
                 new_status_txt,
                 task_id
                 );
    else
        appendStringInfo(&query,
                         "update dwen.task set status = '%s' where id = %d",
                         new_status_txt,
                         task_id
                         );

    MemoryContext work_context;

    if (extra_memory_context_engine == NULL)
        extra_memory_context_engine = AllocSetContextCreate(TopMemoryContext,
                                                            "DWEn engine worker context",
                                                            ALLOCSET_DEFAULT_SIZES);

    MemoryContextReset(extra_memory_context_engine);
    work_context = MemoryContextSwitchTo(extra_memory_context_engine);
    SetCurrentStatementStartTimestamp();
    StartTransactionCommand();
    SPI_connect();
    PushActiveSnapshot(GetTransactionSnapshot());

    PG_TRY();
        {
            //debug_query_string = query.data;
            pgstat_report_activity(STATE_RUNNING, query.data);
            ret = SPI_exec(query.data, 0);


            if (ret >0 ) // Нет ошибки SPI
            {
                if (task_status == DWEN_TASK_STATUS_DONE)
                {
                    resetStringInfo(&query);
                    appendStringInfo(&query,
                    "update dwen.task set status = 'READY' WHERE status = 'WAIT_TASK' and ready_after_task_done = %d",
                                     task_id
                                     );
                    ret = SPI_exec(query.data, 0);

                    if (ret >0 ) // нет ошибки SPI
                    {
                        tud = (int)SPI_processed;
                    }
                    else
                    {
                        tud = 0;
                        spi_err = true;
                    }

                }
            }
            else
            {
                spi_err = true;
            }

            SPI_finish();
            PopActiveSnapshot();

            if (!spi_err)
            {
                CommitTransactionCommand();
                pgstat_report_activity(STATE_IDLE, NULL);
                if (  tud> 0)
                {
                    resetStringInfo(&log_message);
                    appendStringInfo(&log_message, "Changed status from WAIT_TASK to READY for %d task(s)", tud);
                    dwen_log_event(DWEN_LOG_SYS_LOG, log_message.data, task_id,"00000");
                }
            }
            else
            {
                AbortCurrentTransaction();
                pgstat_report_activity(STATE_IDLE, NULL);

                LWLockAcquire(dwen_engine_state->lock, LW_EXCLUSIVE);
                dwen_engine_state->engine_terminated = true;
                dwen_engine_state->engine_active = false;
                LWLockRelease(dwen_engine_state->lock);

                // todo Добавить внутреннй тип ошибки в лог DWEN и передавать ее туда
                resetStringInfo(&log_message);
                appendStringInfo(&log_message, "Unexpected error: engine worker SPI_execute returned %d", ret);
                dwen_log_event(DWEN_LOG_SYS_ERR, log_message.data, 0,"00000"); //// 00000?

                resetStringInfo(&log_message);
                appendStringInfo(&log_message, "Failed to change task status to %s; check the data and correct it before restarting PostgreSQL", new_status_txt);
                dwen_log_event(DWEN_LOG_SYS_ERR, log_message.data, task_id,"00000");

                dwen_log_event(DWEN_LOG_SYS_ERR, "DWEn engine stopped", 0,"00000");

                ereport(WARNING,
                          errmsg("DWEn.en>> Unexpected ERROR: engine worker SPI_execute returned %d", ret)
                          );

                dwen_terminate_executor_workers(false);

                ereport(ERROR,
                        errmsg("Failed to change task status to %s; check the data and correct it before restarting PostgreSQL", new_status_txt)
                        );
            }
        }
    PG_CATCH();
        {
            ErrorData* error_data;
            // elog(LOG, "DWEn ENG >>> 0005555");
            MemoryContextSwitchTo(extra_memory_context_engine);

            error_data = CopyErrorData();

            FlushErrorState();
            LWLockReleaseAll();
            AbortCurrentTransaction();
            MemoryContextSwitchTo(extra_memory_context_engine);

            LWLockAcquire(dwen_engine_state->lock, LW_EXCLUSIVE);
            dwen_engine_state->engine_terminated = true;
            dwen_engine_state->engine_active = false;
            LWLockRelease(dwen_engine_state->lock);

            resetStringInfo(&log_message);
            appendStringInfo(&log_message, "UPDATE dwen.task raised an error: %s", error_data->message);
            dwen_log_event(DWEN_LOG_SYS_ERR, log_message.data, task_id,unpack_sql_state(error_data->sqlerrcode));

            resetStringInfo(&log_message);
            appendStringInfo(&log_message, "Failed to change task status to %s; check the data and correct it before restarting PostgreSQL", new_status_txt);
            dwen_log_event(DWEN_LOG_SYS_ERR, log_message.data, task_id,"00000");

            dwen_log_event(DWEN_LOG_SYS_ERR, "DWEn engine stopped", 0,"00000");

            debug_query_string = query.data;
            ereport(WARNING,
                    errcode(error_data->sqlerrcode),
                    errmsg("DWEn.ew>> UPDATE dwen.task raised an ERROR: %s %s", unpack_sql_state(error_data->sqlerrcode), error_data->message));
            debug_query_string = NULL;

            FreeErrorData(error_data);
            pgstat_report_activity(STATE_IDLE, NULL);

            dwen_terminate_executor_workers(false);
            ereport(WARNING,
                    errmsg("Failed to update task status to %s. All started tasks remain in RUN status. Check and fix the data before restarting PostgreSQL", new_status_txt)
                    );
        }
    PG_END_TRY();

    MemoryContextSwitchTo(work_context);
    MemoryContextReset(extra_memory_context_engine);
    debug_query_string = NULL;
}

void launch_executor_worker(int index)
{
    BgwHandleStatus         status;
    LWLockAcquire(WorkersArr->lock, LW_EXCLUSIVE);

    if (WorkersArr->Workers[index].WorkerStatus == DWEN_WORKER_STATUS_STOPPED)
    {
        WorkersArr->Workers[index].pg_BackgroundWorker.bgw_flags = BGWORKER_SHMEM_ACCESS |
            BGWORKER_BACKEND_DATABASE_CONNECTION;
        WorkersArr->Workers[index].pg_BackgroundWorker.bgw_start_time = BgWorkerStart_RecoveryFinished;
        WorkersArr->Workers[index].pg_BackgroundWorker.bgw_restart_time = BGW_NEVER_RESTART;
        sprintf(WorkersArr->Workers[index].pg_BackgroundWorker.bgw_library_name, "dwen_light");
        sprintf(WorkersArr->Workers[index].pg_BackgroundWorker.bgw_function_name, "dwen_worker_executor");
        snprintf(WorkersArr->Workers[index].pg_BackgroundWorker.bgw_name, BGW_MAXLEN,
                 "pg_dwen executor worker [%02d]",
                 index);
        snprintf(WorkersArr->Workers[index].pg_BackgroundWorker.bgw_type, BGW_MAXLEN, "pg_dwen");
        WorkersArr->Workers[index].pg_BackgroundWorker.bgw_main_arg = Int32GetDatum(index);
        WorkersArr->Workers[index].pg_BackgroundWorker.bgw_notify_pid = MyProcPid;

        if (RegisterDynamicBackgroundWorker(&WorkersArr->Workers[index].pg_BackgroundWorker,
                                            &WorkersArr->Workers[index].pg_BackgroundWorkerHandle))
        {
            // Удалось запустить запускающий поток
            status = WaitForBackgroundWorkerStartup(WorkersArr->Workers[index].pg_BackgroundWorkerHandle,
                                                    &WorkersArr->Workers[index].pid);

            if (status == BGWH_STARTED)
            {
                WorkersArr->Workers[index].WorkerStatus = DWEN_WORKER_STATUS_STARTUP;
                WorkersArr->Workers[index].TaskStatus = DWEN_WORKER_TASK_STATUS_UNDEFINED;
                WorkersArr->Workers[index].start_counter += 1;
            }
            else if (status == BGWH_STOPPED)
            {
                WorkersArr->Workers[index].WorkerStatus = DWEN_WORKER_STATUS_STOPPED;
                WorkersArr->Workers[index].TaskStatus = DWEN_WORKER_TASK_STATUS_UNDEFINED;
                elog(ERROR, "DWEn.ew>> Execution worker[%02d] could not start: BGWH_STOPPED on startup", index);
            }
            else
            {
                WorkersArr->Workers[index].WorkerStatus = DWEN_WORKER_STATUS_STOPPED;
                WorkersArr->Workers[index].TaskStatus = DWEN_WORKER_TASK_STATUS_UNDEFINED;
                elog(ERROR, "DWEn.ew>> Execution worker[%02d] could not start: unexpected error", index);
            }
        }
        else // Не удалось запустить запускающий поток
        {
            ereport(ERROR,
                    (errcode(ERRCODE_INSUFFICIENT_RESOURCES),
                        errmsg("DWEn.ew>> worker[%02d] register failure",index),
                        errhint(
                            "Increase the parameter value [max_worker_processes] or decrease [dwen.max_execution_workers] in postgresql.config"
                        )));
        }
    }
    else
    {
        elog(LOG, "DWEn.ew>> Сannot launch execution worker [%02d]: already started", index);
    }
    LWLockRelease(WorkersArr->lock);
}

static bool dwen_startup_active()
{
    bool is_error_dbo;
    bool is_error_spi;
    bool ret_suspend_engine;
    bool ret_terminate_engine;
    int ret;

	MemoryContext work_context;
	if (extra_memory_context_engine == NULL)
	    extra_memory_context_engine = AllocSetContextCreate(TopMemoryContext,
                                                       "DWEn executor worker context",
                                                       ALLOCSET_DEFAULT_SIZES);

	MemoryContextReset(extra_memory_context_engine);
	work_context = MemoryContextSwitchTo(extra_memory_context_engine);

	SetCurrentStatementStartTimestamp();
	StartTransactionCommand();
	SPI_connect();
	PushActiveSnapshot(GetTransactionSnapshot());
	debug_query_string = query.data;
	pgstat_report_activity(STATE_RUNNING, query.data);

	is_error_dbo = false;
	is_error_spi = false;
    ret_suspend_engine = false;

	PG_TRY();
	{
	    ret = SPI_execute("CALL dwen.startup(p_suspend_engine := NULL)", false, 0);
	    debug_query_string = NULL;

	    if (ret >0 ) // Нет ошибки SPI
	    {
	        if (SPI_processed  == 1)
	        {
	            // Вернулась одна запись - dwen.startup вернул значение
                if (SPI_gettypeid(SPI_tuptable->tupdesc, 1) == BOOLOID) // тип возвращенного результата -  boolean
                {
	                bool  is_null;
	                ret_suspend_engine = DatumGetBool(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &is_null));
                    // Если запрос вернул строку, но в suspend_engine null - это поломанная функция dwen.startup
	                if (is_null)
	                    is_error_dbo = true;
                }
	            else
	                is_error_dbo = true;
	        }
	        else // Процедура dwen.task_execute_string не вернула значение или вернула больше одной строки
                is_error_dbo = true;
	    }
	    else //  Ошибка SPI
	    {
	        is_error_spi = true;
	    }

	    SPI_finish();
	    PopActiveSnapshot();

	    if (!is_error_spi && !is_error_dbo)
	    {
	        CommitTransactionCommand();
	    }
	    else
	    {
	        AbortCurrentTransaction();
	        if (is_error_spi)
	        {
	        	resetStringInfo(&log_message);
	        	appendStringInfo(&log_message, "SPI_execute returned %d", ret);
	        	dwen_log_event(DWEN_LOG_SYS_ERR, log_message.data, 0,"00000"); /// 000000 ???
	        	// todo Добавить внутреннй тип ошибки в лог DWEN и передавать ее туда

	            ereport(ERROR,
                        errmsg("DWEn.ew>> ERROR: SPI_execute returned %d" , ret)
                        );
	        }
	        else if (is_error_dbo)
	        {
	        	resetStringInfo(&log_message);
	        	appendStringInfo(&log_message, "ERROR Procedure dwen.dwen.startup was modified incorrectly");
	        	dwen_log_event(DWEN_LOG_SYS_ERR, log_message.data, 0,"00000"); /// 000000 ???

	            ereport(ERROR,
                        errmsg("DWEn.ew>> ERROR Procedure dwen.startup was modified incorrectly.")
                        );
	        }
	    }
	}
	PG_CATCH();
	{
	    if (ProcDiePending)
	        PG_RE_THROW();

	    debug_query_string = NULL;
	    ErrorData* error_data;
	    MemoryContextSwitchTo(extra_memory_context_engine);
	    error_data = CopyErrorData();
	    FlushErrorState();
	    LWLockReleaseAll();
	    AbortCurrentTransaction();
	    MemoryContextSwitchTo(extra_memory_context_engine);

        resetStringInfo(&log_message);
        appendStringInfo(&log_message, "CALL dwen.startup raised an error: %s %s", unpack_sql_state(error_data->sqlerrcode), error_data->message);
        dwen_log_event(DWEN_LOG_SYS_ERR, log_message.data, 0,unpack_sql_state(error_data->sqlerrcode));

	    FreeErrorData(error_data);
	    pgstat_report_activity(STATE_IDLE, NULL);

        debug_query_string = query.data;
        ereport(ERROR,
                errcode(error_data->sqlerrcode),
                errmsg("DWEn.ew>> %s", log_message.data));
	}
	PG_END_TRY();

	MemoryContextSwitchTo(work_context);
	MemoryContextReset(extra_memory_context_engine);

	pgstat_report_stat(true); // todo проверить а нужна ли она тут?
	pgstat_report_activity(STATE_IDLE, NULL);

    return !ret_suspend_engine;
}

static void dwen_terminate_executor_workers(bool update_task_status_to_ready)
{
    uint8_t worker_status;
    uint8_t worker_task_status;
    int32_t worker_task_id;
    pid_t pid;
    
    for (int ind = 0; ind < dwen_active_execution_workers_count; ind++)
    {
        LWLockAcquire(WorkersArr->lock, LW_SHARED);
        worker_status = WorkersArr->Workers[ind].WorkerStatus;
        worker_task_status = WorkersArr->Workers[ind].TaskStatus;

        /* Сбрасываем статус воркера и задачи */
        WorkersArr->Workers[ind].WorkerStatus = DWEN_WORKER_STATUS_STOPPED;
        WorkersArr->Workers[ind].TaskStatus = DWEN_WORKER_TASK_STATUS_UNDEFINED;

        worker_task_id = WorkersArr->Workers[ind].TaskId;
        pid = WorkersArr->Workers[ind].pid;

        LWLockRelease(WorkersArr->lock);

        if (!(worker_status == DWEN_WORKER_STATUS_STOPPED
            || worker_status == DWEN_WORKER_STATUS_UNDEFINED))
        {
            if (kill(pid, SIGTERM) == 0)
            {
                ereport(WARNING, (errmsg("DWEn.ew>> Sent SIGTERM to execution worker [%02d] / PID %d",ind, pid)));

                resetStringInfo(&log_message);
                appendStringInfo(&log_message, "Sent SIGTERM to execution worker [%02d] / PID %d",ind, pid);
                dwen_log_event(DWEN_LOG_SYS_LOG, log_message.data, 0,"00000");   //// 00000 ?
            }

            if (worker_status == DWEN_WORKER_STATUS_ACTIVE
                && worker_task_status == DWEN_WORKER_TASK_STATUS_EXECUTION)
            {
                if (update_task_status_to_ready)
                {
                    /* Сбрасываем статус задачи */
                    set_task_status(worker_task_id,DWEN_TASK_STATUS_READY);
                }
                else
                {
                    ereport(WARNING, (errmsg("DWEn.ew>> Task %d: status in dwen.task remains RUN. Check and correct the data before restarting PostgreSQL",ind, pid)));

                    resetStringInfo(&log_message);
                    appendStringInfo(&log_message, "Task status in dwen.task remains RUN. Check and correct the data before restarting PostgreSQL",ind, pid);
                    dwen_log_event(DWEN_LOG_SYS_LOG, log_message.data, worker_task_id,"00000");   //// 00000 ?
                }
            }
        }
    }
}


static const char timer_proc_minute_txt[] = "CALL dwen.timer_minute()";
static const char timer_proc_hour_txt[] = "CALL dwen.timer_hour()";
static const char timer_proc_day_txt[] = "CALL dwen.timer_day()";



static void execute_timer_procedure(uint8_t timer_proc_type)
{
    const char* timer_proc_txt;

    int ret;


    switch (timer_proc_type)
    {
        case DWEN_TIMER_PROC_MINUTE:
            timer_proc_txt = timer_proc_minute_txt;
            break;

        case DWEN_TIMER_PROC_HOUR:
            timer_proc_txt = timer_proc_hour_txt;
            break;

        case DWEN_TIMER_PROC_DAY:
            timer_proc_txt = timer_proc_day_txt;
            break;
    }

    MemoryContext work_context;

    if (extra_memory_context_engine == NULL)
        extra_memory_context_engine = AllocSetContextCreate(TopMemoryContext,
                                                            "DWEn engine worker context",
                                                            ALLOCSET_DEFAULT_SIZES);

    MemoryContextReset(extra_memory_context_engine);
    work_context = MemoryContextSwitchTo(extra_memory_context_engine);
    SetCurrentStatementStartTimestamp();
    StartTransactionCommand();
    SPI_connect();
    PushActiveSnapshot(GetTransactionSnapshot());

    PG_TRY();
        {
            //debug_query_string = query.data;
            pgstat_report_activity(STATE_RUNNING, query.data);
            ret = SPI_exec(timer_proc_txt, 0);
            SPI_finish();
            PopActiveSnapshot();

            if (ret >0 ) // Нет ошибки SPI
            {
                CommitTransactionCommand();
                pgstat_report_activity(STATE_IDLE, NULL);
            }
            else
            {
                AbortCurrentTransaction();

                ereport(WARNING,
                        errmsg("DWEn.en>> ERROR: Unexpected error: engine worker SPI_execute returned %d", ret),
                        errhint("Try restarting PostgreSQL")
                        );

                // todo Добавить внутреннй тип ошибки в лог DWEN и передавать ее туда
                resetStringInfo(&log_message);
                appendStringInfo(&log_message, "Unexpected error: engine worker SPI_execute returned %d", ret);
                dwen_log_event(DWEN_LOG_SYS_ERR, log_message.data, 0,"00000"); //// 00000?
                dwen_log_event(DWEN_LOG_SYS_ERR, "Try restarting PostgreSQL", 0,"00000"); /// 000000 ???
            }
        }
    PG_CATCH();
        {
            ErrorData* error_data;
            // elog(LOG, "DWEn ENG >>> 0005555");
            MemoryContextSwitchTo(extra_memory_context_engine);

            error_data = CopyErrorData();

            FlushErrorState();
            LWLockReleaseAll();
            AbortCurrentTransaction();
            MemoryContextSwitchTo(extra_memory_context_engine);

            LWLockAcquire(dwen_engine_state->lock, LW_EXCLUSIVE);
            dwen_engine_state->engine_active = false;
            LWLockRelease(dwen_engine_state->lock);

            resetStringInfo(&log_message);
            appendStringInfo(&log_message, "%s raised an error: %s", timer_proc_txt, error_data->message);
            dwen_log_event(DWEN_LOG_SYS_ERR, log_message.data, 0,unpack_sql_state(error_data->sqlerrcode));

            debug_query_string = query.data;
            ereport(WARNING,
                    errcode(error_data->sqlerrcode),
                    errmsg("DWEn.ew>> %s raised an ERROR: %s %s", timer_proc_txt, unpack_sql_state(error_data->sqlerrcode), error_data->message));
            debug_query_string = NULL;

            FreeErrorData(error_data);
            pgstat_report_activity(STATE_IDLE, NULL);
        }
    PG_END_TRY();

    MemoryContextSwitchTo(work_context);
    MemoryContextReset(extra_memory_context_engine);
    debug_query_string = NULL;
}