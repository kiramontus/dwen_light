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
-----
-- CREATE SCHEMA int_extsys;

CREATE SCHEMA dwen;
ALTER SCHEMA dwen OWNER TO dwen;

DROP SCHEMA dwen CASCADE;

DROP SEQUENCE IF EXISTS dwen_task_id;
CREATE SEQUENCE dwen_task_id;

DROP TABLE IF EXISTS dwen.task;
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
    ADD CONSTRAINT dwen_task_self_reference_protection
        CHECK (coalesce(ready_after_task_done,-1) <> id);

ALTER TABLE dwen.task
    ADD CONSTRAINT dwen_task_timeout_minutes_nn
        CHECK ( timeout_minutes >= 0 );

--
ALTER TABLE dwen.task
    ADD COLUMN ready_after_task_done INT NULL;

ALTER TABLE dwen.task
    ADD COLUMN ready_after_timestamptz TIMESTAMPTZ NULL;
--
DROP FUNCTION dwen.new_task;
CREATE OR REPLACE FUNCTION dwen.new_task(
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
        dwen.task2(id,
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



DROP TABLE IF EXISTS dwen.log;
CREATE TABLE dwen.log
(
    event_at TIMESTAMPTZ NOT NULL,
    type     VARCHAR(10) NOT NULL,
    message  TEXT        NOT NULL,
    task_id  INTEGER     NOT NULL,
    errcode  CHAR(5)     NULL
);
ALTER TABLE dwen.log
    DROP CONSTRAINT dwen_log_type;
ALTER TABLE dwen.log
    ADD CONSTRAINT dwen_log_type
        CHECK ( type IN ('SYS_LOG', 'SYS_ERR', 'ERROR', 'WARNING', 'INFO', 'TRACE'));

DROP PROCEDURE dwen.log_event;
CREATE OR REPLACE PROCEDURE dwen.log_event(
    IN p_event_type VARCHAR(10),
    IN p_event_text VARCHAR(3000),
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

------------------------------------------------------------------------------------------------------------------------
-- DWEN Task start procedure
------------------------------------------------------------------------------------------------------------------------

DROP PROCEDURE dwen.task_execute_string;
CREATE OR REPLACE PROCEDURE dwen.task_execute_string(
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

DO
$$
    DECLARE
        v_sql     TEXT;
        p_task_id INT;
    BEGIN
        p_task_id = 4;
        SELECT execute_string INTO v_sql FROM dwen.task WHERE id = 136;
        v_sql := REPLACE(v_sql, '#task_id#', p_task_id);
        RAISE NOTICE '%', v_sql;
    END;
$$;
------------------------------------------------------------------------------------------------------------------------
-- DWEN Startup procedure
------------------------------------------------------------------------------------------------------------------------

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

DO
$$
    DECLARE
        v_res BOOLEAN;
    BEGIN
        CALL dwen.startup(p_suspend_engine := v_res);
        RAISE NOTICE 'res = %', v_res;
    END;

$$ LANGUAGE plpgsql;


-----------------------------------------------------------------------------------------------------------------------
-- DWEN Task start procedure
------------------------------------------------------------------------------------------------------------------------

DROP PROCEDURE dwen.timer_minute;
CREATE OR REPLACE PROCEDURE dwen.timer_minute(
) AS
$$
BEGIN

    --     INSERT INTO
--         dwen.task
--     (status, execute_string, timeout_minutes)
--     VALUES
--         ('READY',
--          'call dwen.dev_test_proc2(p_task_id := #task_id#)',
--          3);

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


DROP PROCEDURE dwen.timer_hour;
CREATE OR REPLACE PROCEDURE dwen.timer_hour(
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


DROP PROCEDURE dwen.timer_day;
CREATE OR REPLACE PROCEDURE dwen.timer_day(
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