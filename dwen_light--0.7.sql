-- complain if script is sourced in psql, rather than via CREATE EXTENSION
\echo Use "CREATE EXTENSION dwen_light" to load this file. \quit

DO
$$
    BEGIN
        IF NOT EXISTS (SELECT
        FROM
            pg_catalog.pg_roles
        WHERE
            rolname = 'dwen') THEN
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

CREATE SEQUENCE dwen_task_id;

CREATE TABLE dwen.task
(
    id                    INTEGER     NOT NULL DEFAULT NEXTVAL('dwen_task_id'::REGCLASS),
    status                VARCHAR(10) NOT NULL,
    execute_string        TEXT        NULL,
    started_at            TIMESTAMPTZ NULL,
    finished_at           TIMESTAMPTZ NULL,
    timeout_minutes       INT         NOT NULL DEFAULT 60,
    ready_after_task_done INT         NULL,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

ALTER TABLE dwen.task
    ADD CONSTRAINT pk_task_id PRIMARY KEY (id);

ALTER TABLE dwen.task
    ADD CONSTRAINT fk_task_ready_after_task_done FOREIGN KEY (ready_after_task_done)
        REFERENCES dwen.task(id);

ALTER TABLE dwen.task
    ADD CONSTRAINT dwen_task_self_reference_protection
        CHECK (coalesce(ready_after_task_done,-1) <> id);

ALTER TABLE dwen.task
    ADD CONSTRAINT dwen_task_timeout_minutes_nn
        CHECK ( timeout_minutes >= 0 );

ALTER TABLE dwen.task
    ADD CONSTRAINT dwen_task_status
        CHECK ( status IN ('WAIT', 'WAIT_TASK', 'READY', 'RUN', 'DONE', 'ERROR', 'TIMEOUT', 'CANCELED'));

CREATE FUNCTION dwen.new_task(
    IN p_task_status VARCHAR(10),
    IN p_execute_string TEXT,
    IN p_timeout_minutes INTEGER DEFAULT 60,
    IN p_ready_after_task INTEGER DEFAULT NULL)
    RETURNS INTEGER AS
$$
DECLARE
    v_new_task_id INTEGER;
BEGIN
    v_new_task_id := NEXTVAL('dwen_task_id'::REGCLASS);

    INSERT INTO
        dwen.task( id,
                   status,
                   execute_string,
                   timeout_minutes,
                   ready_after_task_done)
    VALUES
        (v_new_task_id,
         p_task_status,
         p_execute_string,
         p_timeout_minutes,
         p_ready_after_task);

    RETURN v_new_task_id;
END;
$$ LANGUAGE plpgsql;

CREATE PROCEDURE dwen.task_execute_string(
    IN p_task_id INTEGER, -- Номер задачи
    OUT error BOOLEAN
) AS
$$
DECLARE
    v_sql TEXT;
BEGIN
    SELECT execute_string INTO v_sql FROM dwen.task WHERE id = p_task_id;
    v_sql := REPLACE(v_sql, '#task_id#', p_task_id::TEXT);
    EXECUTE v_sql;

    error := FALSE;
    -- error := null;

EXCEPTION
    WHEN OTHERS THEN CALL dwen.log_event(p_event_type := 'ERROR',
                                         p_event_text := 'Execute string raised an error: ' || sqlerrm,
                                         p_task_id := p_task_id,
                                         p_errcode := sqlstate);

        error := TRUE;
END;

$$ LANGUAGE plpgsql;


CREATE TABLE dwen.log
(
    event_at TIMESTAMPTZ NOT NULL,
    type     VARCHAR(10) NOT NULL,
    message  TEXT        NOT NULL,
    task_id  INTEGER     NOT NULL,
    errcode  CHAR(5)     NULL
);

ALTER TABLE dwen.log
    ADD CONSTRAINT dwen_log_type
        CHECK ( type IN ('SYS_LOG', 'SYS_ERR', 'ERROR', 'WARNING', 'INFO', 'TRACE'));


CREATE OR REPLACE PROCEDURE dwen.log_event(
    IN p_event_type VARCHAR(10),
    IN p_event_text TEXT,
    IN p_task_id INTEGER,
    IN p_errcode CHAR(5) DEFAULT '00000')
AS
$$
DECLARE
    v_log_level text;
    v_write_log bool;
BEGIN
    v_write_log = TRUE;

    v_log_level := current_setting('dwen.log_level');
    IF v_log_level NOT IN ('OFF', 'SYS_ERR', 'SYS_LOG', 'ERROR', 'WARNING', 'INFO', 'TRACE') THEN
        v_log_level = 'INFO';
    END IF;

    IF v_log_level = 'INFO'
        AND p_event_type NOT IN ('SYS_ERR', 'SYS_LOG', 'ERROR', 'WARNING', 'INFO') THEN
        v_write_log = FALSE;
    ELSIF v_log_level = 'WARNING'
        AND p_event_type NOT IN ('SYS_ERR', 'SYS_LOG', 'ERROR', 'WARNING') THEN
        v_write_log = FALSE;
    ELSIF v_log_level = 'ERROR'
        AND p_event_type NOt IN ('SYS_ERR', 'SYS_LOG', 'ERROR') THEN
        v_write_log = FALSE;
    ELSIF v_log_level = 'SYS_LOG'
        AND p_event_type NOT IN ('SYS_ERR', 'SYS_LOG') THEN
        v_write_log = FALSE;
    ELSIF v_log_level = 'SYS_ERR'
        AND p_event_type NOT IN ('SYS_ERR') THEN
        v_write_log = FALSE;
    ELSIF v_log_level = 'OFF' THEN
        v_write_log = FALSE;
    END IF;

    IF v_write_log = TRUE THEN
        INSERT INTO
            dwen.log (event_at,
                      type,
                      message,
                      task_id,
                      errcode)
        VALUES
            (CLOCK_TIMESTAMP(),
             p_event_type,
             p_event_text,
             p_task_id,
             p_errcode);
    END IF;
END;
$$ LANGUAGE plpgsql;


CREATE PROCEDURE dwen.startup(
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
            UPDATE dwen.task SET status = 'READY' WHERE id = v_rec.id;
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


CREATE PROCEDURE dwen.timer_minute(
) AS
$$
BEGIN

    CALL dwen.log_event(p_event_type := 'TRACE',
                        p_event_text := 'dwen.timer_minute tick-tock',
                        p_task_id := 0,
                        p_errcode := '00000');

EXCEPTION
    WHEN OTHERS THEN CALL dwen.log_event(p_event_type := 'SYS_ERR',
                                         p_event_text := 'dwen.timer_minute raised an error: ' || sqlerrm,
                                         p_task_id := 0,
                                         p_errcode := sqlstate);
END;

$$ LANGUAGE plpgsql;


CREATE PROCEDURE dwen.timer_hour(
) AS
$$
BEGIN

    CALL dwen.log_event(p_event_type := 'TRACE',
                        p_event_text := 'dwen.timer_hour tick-tock',
                        p_task_id := 0,
                        p_errcode := '00000');

EXCEPTION
    WHEN OTHERS THEN CALL dwen.log_event(p_event_type := 'SYS_ERR',
                                         p_event_text := 'dwen.timer_hour raised an error: ' || sqlerrm,
                                         p_task_id := 0,
                                         p_errcode := sqlstate);
END;

$$ LANGUAGE plpgsql;

CREATE PROCEDURE dwen.timer_day(
) AS
$$
BEGIN

    CALL dwen.log_event(p_event_type := 'TRACE',
                        p_event_text := 'dwen.timer_day tick-tock',
                        p_task_id := 0,
                        p_errcode := '00000');

EXCEPTION
    WHEN OTHERS THEN CALL dwen.log_event(p_event_type := 'SYS_ERR',
                                         p_event_text := 'dwen.timer_day raised an error: ' || sqlerrm,
                                         p_task_id := 0,
                                         p_errcode := sqlstate);
END;

$$ LANGUAGE plpgsql;

CREATE FUNCTION dwen.dwen_suspend_engine()
    RETURNS CSTRING
AS
'MODULE_PATHNAME',
'dwen_suspend_engine'
    LANGUAGE c;

CREATE FUNCTION dwen.dwen_resume_engine()
    RETURNS CSTRING
AS
'MODULE_PATHNAME',
'dwen_resume_engine'
    LANGUAGE c;

CREATE FUNCTION dwen.dwen_terminate_task(task_id INT)
    RETURNS CSTRING
AS
'MODULE_PATHNAME',
'dwen_terminate_task'
    LANGUAGE c;

CREATE FUNCTION dwen.dwen_status_monitor()
    RETURNS TABLE
            (
                PID                INT,
                WORKER             TEXT,
                STATUS             TEXT,
                TASK_STATUS        TEXT,
                TASK_ID            INT,
                MINUTES_TO_TIMEOUT INT
            )
AS
'MODULE_PATHNAME',
'dwen_status_monitor'
    LANGUAGE c VOLATILE;