-- complain if script is sourced in psql, rather than via CREATE EXTENSION
\echo Use "CREATE EXTENSION dwen_light" to load this file. \quit

DO
$$
    BEGIN
        IF NOT EXISTS (
            SELECT FROM pg_catalog.pg_roles
            WHERE rolname = 'dwen'
        ) THEN
            CREATE ROLE dwen;
        END IF;
    END
$$;

GRANT ALL PRIVILEGES ON SCHEMA dwen TO dwen;

ALTER DEFAULT PRIVILEGES IN SCHEMA dwen
    GRANT ALL PRIVILEGES ON TABLES TO dwen;

ALTER DEFAULT PRIVILEGES IN SCHEMA dwen
    GRANT ALL PRIVILEGES ON SEQUENCES TO dwen;

ALTER DEFAULT PRIVILEGES IN SCHEMA dwen
    GRANT ALL PRIVILEGES ON ROUTINES TO dwen;

ALTER DEFAULT PRIVILEGES IN SCHEMA dwen
    GRANT ALL PRIVILEGES ON TYPES TO dwen;

DROP TABLE IF EXISTS dwen.task;
CREATE TABLE dwen.task
(
    id              INTEGER GENERATED ALWAYS AS IDENTITY NOT NULL,
    status          VARCHAR(10)                          NOT NULL,
    execute_string  TEXT                                 NULL,
    started_at      TIMESTAMPTZ                          NULL,
    finished_at     TIMESTAMPTZ                          NULL,
    timeout_minutes INT                                  NOT NULL DEFAULT 60,
    created_at      TIMESTAMPTZ                          NOT NULL DEFAULT CURRENT_TIMESTAMP
);

ALTER TABLE dwen.task
    ADD CONSTRAINT dwen_task_timeout_minutes_nn
        CHECK ( timeout_minutes >= 0 );


DROP PROCEDURE IF EXISTS dwen.task_execute_string(
    IN p_task_id INTEGER, -- Номер задачи
    OUT error BOOLEAN
);

CREATE OR REPLACE PROCEDURE dwen.task_execute_string(
    IN p_task_id INTEGER, -- Номер задачи
    OUT error BOOLEAN
) AS
$$
DECLARE
    v_sql text;
BEGIN
    select execute_string into v_sql from dwen.task where id = p_task_id;

    EXECUTE v_sql;

    CALL dwen.log_event(p_event_type := 'INFO',
                        p_event_text := '[task_execute_string]  TASK DONE',
                        p_task_id := p_task_id,
                        p_errcode := '00000');
    error := false;
EXCEPTION
    WHEN OTHERS THEN CALL dwen.log_event(p_event_type := 'ERROR',
                                         p_event_text := '[task_execute_string] ' || sqlerrm,
                                         p_task_id := p_task_id,
                                         p_errcode := sqlstate);

        error := true;
END;

$$ LANGUAGE plpgsql;


DROP TABLE IF EXISTS dwen.log;
CREATE TABLE dwen.log
(
    event_at TIMESTAMPTZ   NOT NULL,
    type     varchar(10) NOT NULL,
    message  text        NOT NULL,
    task_id  integer     NOT NULL,
    errcode  char(5)     NULL
);

ALTER TABLE dwen.log
    ADD CONSTRAINT dwen_log_type
        CHECK ( type IN ('SYS_LOG', 'SYS_ERR', 'ERROR', 'WARNING', 'INFO', 'TRACE'));

CREATE OR REPLACE PROCEDURE dwen.log_event(
    IN p_event_type varchar(10),
    IN p_event_text varchar(3000),
    IN p_task_id integer,
    IN p_errcode char(5) default '00000')
AS
$$
BEGIN
    INSERT INTO dwen.log (event_at,
                          type,
                          message,
                          task_id,
                          errcode)
    VALUES (CLOCK_TIMESTAMP(),
            p_event_type,
            p_event_text,
            p_task_id,
            p_errcode);
END;
$$ LANGUAGE plpgsql;

DROP PROCEDURE IF EXISTS dwen.startup;
CREATE OR REPLACE PROCEDURE dwen.startup(
    OUT p_suspend_engine BOOLEAN
) AS
$$
DECLARE
    v_cur CURSOR IS (SELECT
                         id,
                         status,
                         started_at
    FROM
        dwen.task
    WHERE
        status = 'RUN'
    ORDER BY
        id);
BEGIN
    IF EXISTS (SELECT 1 FROM dwen.task WHERE status = 'RUN')
    THEN
        CALL dwen.log_event(p_event_type := 'SYS_LOG',
                            p_event_text := 'DWEN workers were terminated incorrectly: found tasks in RUN status at startup',
                            p_task_id := 0,
                            p_errcode := '00000');
    END IF;

    FOR v_rec IN v_cur
        LOOP
            CALL dwen.log_event(p_event_type := 'SYS_LOG',
                                p_event_text :=
                                    'Task started at ' || TO_CHAR(v_rec.started_at, 'YYYY-MM-DD HH24:MI:SS TZH:TZM') ||
                                    ': status changed from RUN to READY',
                                p_task_id := v_rec.id,
                                p_errcode := '00000');
            UPDATE dwen.task set status = 'READY' WHERE id = v_rec.id;
        END LOOP;

    p_suspend_engine := FALSE;
    -- EXCEPTION
/*  Не добавляйте блок exception.
    Если произошла ошибка выполнения - она отлавливается внутри engine worker и завершает работу всего расширения.
    При такой ошибке исправьте эту процедуру и перезапустите PostgreSQL
    Если необходимо реализовать дополнительные проверки, которые должны запустить расширение в режиме suspended
    - установитье p_suspend_engine := FALSE;
    В таком случае DWEn engine worker будет запущен в режиме SUSPENDED и не будет запускать задачи в статусе READY,
    пока не будет вызвана функция dwen.dwen_resume_engine(), например так: "SELECT dwen.dwen_resume_engine()"
*/
END;
$$ LANGUAGE plpgsql;


CREATE or REPLACE FUNCTION dwen.dwen_resume_engine()
    RETURNS cstring
AS
'MODULE_PATHNAME',
'dwen_resume_engine'
    LANGUAGE c;

CREATE or REPLACE FUNCTION dwen.dwen_terminate_task(task_id int)
    RETURNS cstring
AS
'MODULE_PATHNAME',
'dwen_terminate_task'
    LANGUAGE c;

CREATE FUNCTION dwen.dwen_status_monitor()
    RETURNS TABLE (pid int, worker text, status text, task_status text, task_id int, minutes_to_timeout int)
AS 'MODULE_PATHNAME', 'dwen_status_monitor'
    LANGUAGE C VOLATILE;