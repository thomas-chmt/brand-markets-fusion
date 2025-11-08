SET SERVEROUTPUT ON FEEDBACK OFF VERIFY OFF
-- (Re)create APP.SIGNALS_RAW with proper types and uppercase column names.
-- If the table exists with the wrong shape (e.g., JSON as VARCHAR2(255)), drop and recreate.

DECLARE v_exists NUMBER := 0;
BEGIN
  SELECT COUNT(*) INTO v_exists FROM user_tables WHERE table_name='SIGNALS_RAW';
  IF v_exists = 1 THEN
    -- Check columns/data types quickly; if not matching, drop.
    DECLARE v_ok NUMBER := 0; v_cnt NUMBER;
    BEGIN
      SELECT COUNT(*) INTO v_cnt FROM user_tab_columns
        WHERE table_name='SIGNALS_RAW' AND column_name='INGEST_TS' AND data_type LIKE 'TIMESTAMP%';
      v_ok := v_ok + CASE WHEN v_cnt=1 THEN 1 ELSE 0 END;

      SELECT COUNT(*) INTO v_cnt FROM user_tab_columns
        WHERE table_name='SIGNALS_RAW' AND column_name='TOPIC' AND data_type='VARCHAR2' AND data_length >= 200;
      v_ok := v_ok + CASE WHEN v_cnt=1 THEN 1 ELSE 0 END;

      SELECT COUNT(*) INTO v_cnt FROM user_tab_columns
        WHERE table_name='SIGNALS_RAW' AND column_name='JSON' AND data_type='CLOB';
      v_ok := v_ok + CASE WHEN v_cnt=1 THEN 1 ELSE 0 END;

      SELECT COUNT(*) INTO v_cnt FROM user_tab_columns
        WHERE table_name='SIGNALS_RAW' AND column_name='TS' AND data_type='VARCHAR2';
      v_ok := v_ok + CASE WHEN v_cnt=1 THEN 1 ELSE 0 END;

      IF v_ok <> 4 THEN
        EXECUTE IMMEDIATE 'DROP TABLE APP.SIGNALS_RAW PURGE';
        v_exists := 0;
      END IF;
    END;
  END IF;

  IF v_exists = 0 THEN
    EXECUTE IMMEDIATE q'[
      CREATE TABLE APP.SIGNALS_RAW (
        INGEST_TS TIMESTAMP,
        TOPIC     VARCHAR2(200),
        JSON      CLOB,
        TS        VARCHAR2(100)
      )
    ]';
  END IF;
END;
/
EXIT
