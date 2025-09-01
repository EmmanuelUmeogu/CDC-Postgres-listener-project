-- Create demo users table
CREATE TABLE IF NOT EXISTS public.users (
  id BIGSERIAL PRIMARY KEY,
  email TEXT NOT NULL UNIQUE,
  full_name TEXT,
  is_active BOOLEAN NOT NULL DEFAULT TRUE,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ
);

-- Generic CDC events table
CREATE TABLE IF NOT EXISTS public.cdc_events (
  id BIGSERIAL PRIMARY KEY,
  schema_name TEXT NOT NULL,
  table_name  TEXT NOT NULL,
  op          CHAR(1) NOT NULL,     -- c,u,d
  pk          JSONB NOT NULL,        -- {"id": 123}
  before      JSONB,
  after       JSONB,
  ts          TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Trigger function capturing row changes for 'users'
CREATE OR REPLACE FUNCTION public.users_cdc_trigger_fn()
RETURNS TRIGGER AS $$
DECLARE
  v_op CHAR(1);
  v_pk JSONB;
BEGIN
  IF (TG_OP = 'INSERT') THEN
    v_op := 'c';
    v_pk := jsonb_build_object('id', NEW.id);
    INSERT INTO public.cdc_events(schema_name, table_name, op, pk, before, after)
    VALUES (TG_TABLE_SCHEMA, TG_TABLE_NAME, v_op, v_pk, NULL, to_jsonb(NEW));
    RETURN NEW;

  ELSIF (TG_OP = 'UPDATE') THEN
    v_op := 'u';
    v_pk := jsonb_build_object('id', NEW.id);
    INSERT INTO public.cdc_events(schema_name, table_name, op, pk, before, after)
    VALUES (TG_TABLE_SCHEMA, TG_TABLE_NAME, v_op, v_pk, to_jsonb(OLD), to_jsonb(NEW));
    RETURN NEW;

  ELSIF (TG_OP = 'DELETE') THEN
    v_op := 'd';
    v_pk := jsonb_build_object('id', OLD.id);
    INSERT INTO public.cdc_events(schema_name, table_name, op, pk, before, after)
    VALUES (TG_TABLE_SCHEMA, TG_TABLE_NAME, v_op, v_pk, to_jsonb(OLD), NULL);
    RETURN OLD;
  END IF;

  RETURN NULL;
END;
$$ LANGUAGE plpgsql;

-- Per-table triggers (users)
DROP TRIGGER IF EXISTS trg_users_cdc_iud ON public.users;
CREATE TRIGGER trg_users_cdc_iud
AFTER INSERT OR UPDATE OR DELETE ON public.users
FOR EACH ROW EXECUTE FUNCTION public.users_cdc_trigger_fn();
