drop table dwen.dev_tab;
CREATE TABLE if not exists dwen.dev_tab
(
    id              integer generated always as identity not null,
    field_int       integer                              null,
    field_text      text                                 null,
    field_timestamp timestamp                            null
);
GRANT ALL PRIVILEGES ON TABLE dwen.dev_tab TO dwen;

-----------------------------------------------------------------------------------------------------------------------
-- DWEN Процедура загрузки
------------------------------------------------------------------------------------------------------------------------

DROP PROCEDURE dwen.dev_test_proc();
CREATE OR REPLACE PROCEDURE dwen_sandbox.dev_test_proc2(
 IN p_task_id integer
) AS
$$
--DECLARE

BEGIN

--     insert into dwen.dev_tab (field_int, field_text, field_timestamp)
--     VALUES (999, 'xxxxxxxx', clock_timestamp());
--     PERFORM PG_SLEEP(10);

    CALL dwen.log_event(p_event_type := 'TRACE',
                        p_event_text := 'LOG TRACE FROM executed task string',
                        p_task_id := p_task_id,
                        p_errcode := '00000');
    CALL dwen.log_event(p_event_type := 'INFO',
                        p_event_text := 'LOG INFO FROM executed task string',
                        p_task_id := p_task_id,
                        p_errcode := '00000');
    CALL dwen.log_event(p_event_type := 'WARNING',
                        p_event_text := 'LOG WARNING FROM executed task string',
                        p_task_id := p_task_id,
                        p_errcode := '00000');
    CALL dwen.log_event(p_event_type := 'ERROR',
                        p_event_text := 'LOG ERROR FROM executed task string',
                        p_task_id := p_task_id,
                        p_errcode := '00000');
    CALL dwen.log_event(p_event_type := 'SYS_LOG',
                        p_event_text := 'LOG SYS_LOG FROM executed task string',
                        p_task_id := p_task_id,
                        p_errcode := '00000');
    CALL dwen.log_event(p_event_type := 'SYS_ERR',
                        p_event_text := 'LOG SYS_ERR FROM executed task string',
                        p_task_id := p_task_id,
                        p_errcode := '00000');


END;

$$ LANGUAGE plpgsql;
GRANT INSERT on table dwen.dev_tab to dwen;
GRANT ALL PRIVILEGES ON ROUTINE dwen_sandbox.dev_test_proc2 TO dwen;

insert into dwen.task
( status, execute_string, timeout_minutes)
VALUES ('READY',
        'call dwen_sandbox.dev_test_proc2(p_task_id := #task_id#)',
        1);



select * from dwen.task
order by id desc;

GRANT ALL PRIVILEGES ON ROUTINE dwen.dev_test_proc TO dwen;

DO
$$
--DECLARE

    BEGIN

        call dwen_sandbox.dev_test_proc2(p_task_id := 0);
            END;

$$ LANGUAGE plpgsql;

select *
from dwen.dev_tab;

CREATE OR REPLACE PROCEDURE dwen.dev_test_proc3(
    IN p_task_id integer
) AS
$$
--DECLARE

BEGIN

    insert into dwen.dev_tab (field_int, field_text, field_timestamp)
    VALUES (999, 'xxxxxxxx', clock_timestamp());
    --PERFORM PG_SLEEP(230);

    CALL dwen.log_event(p_event_type := 'TRACE',
                        p_event_text := 'LOG STRING FROM executed task string3',
                        p_task_id := p_task_id,
                        p_errcode := '00000');

END;

$$ LANGUAGE plpgsql;

INSERT INTO
    dwen.task
(status, execute_string, timeout_minutes)
VALUES
    ('READY',
     'call schema1.dev_test_proc2(p_task_id := #task_id#)',
     1);