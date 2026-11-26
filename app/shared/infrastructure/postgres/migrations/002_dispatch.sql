-- Additive execution schema. 001 and all existing records/ledger/savers stay intact.
CREATE TABLE dispatch_outbox (
    operation_collection text COLLATE "C" NOT NULL,
    operation_id text COLLATE "C" PRIMARY KEY,
    session_id text COLLATE "C" NOT NULL,
    version integer NOT NULL DEFAULT 1 CHECK (version=1),
    revision bigint NOT NULL DEFAULT 0 CHECK (revision>=0),
    generation uuid NOT NULL DEFAULT gen_random_uuid(),
    state text NOT NULL DEFAULT 'ready'
        CHECK (state IN ('ready','sending','unknown','accepted','done')),
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts>=0),
    name_attempts integer NOT NULL DEFAULT 0 CHECK (name_attempts>=0),
    owner uuid,
    lease_until timestamptz,
    due_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    last_error text,
    FOREIGN KEY (operation_collection,operation_id) REFERENCES records(collection,id),
    CHECK ((state='sending') = (owner IS NOT NULL AND lease_until IS NOT NULL))
);
CREATE INDEX dispatch_due ON dispatch_outbox(due_at,operation_id) WHERE state<>'done';
CREATE TABLE dispatch_cursor (
    singleton boolean PRIMARY KEY CHECK(singleton),
    after_id text COLLATE "C" NOT NULL DEFAULT '',
    ceiling text COLLATE "C" NOT NULL DEFAULT ''
);
INSERT INTO dispatch_cursor(singleton) VALUES(true);
CREATE FUNCTION guard_dispatch() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p jsonb; op jsonb;
BEGIN
    SELECT policy INTO p FROM repository_metadata WHERE singleton;
    SELECT value INTO op FROM records
        WHERE collection=NEW.operation_collection AND id=NEW.operation_id;
    IF NEW.operation_collection <> p->>'operation_collection' OR
       op IS NULL OR op->>'session_id' IS DISTINCT FROM NEW.session_id OR
       op->>'operation_id' IS DISTINCT FROM NEW.operation_id THEN
        RAISE EXCEPTION 'invalid dispatch reference' USING ERRCODE='23514';
    END IF;
    IF TG_OP='UPDATE' AND (
        NEW.revision <> OLD.revision+1 OR
        NEW.operation_id <> OLD.operation_id OR
        NEW.operation_collection <> OLD.operation_collection OR
        NEW.session_id <> OLD.session_id OR NEW.created_at <> OLD.created_at
    ) THEN RAISE EXCEPTION 'invalid dispatch revision' USING ERRCODE='23514'; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER dispatch_guard BEFORE INSERT OR UPDATE ON dispatch_outbox
FOR EACH ROW EXECUTE FUNCTION guard_dispatch();
CREATE FUNCTION guard_dispatched_operation() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE intent dispatch_outbox%ROWTYPE;
BEGIN
    SELECT * INTO intent FROM dispatch_outbox
        WHERE operation_collection=OLD.collection AND operation_id=OLD.id;
    IF FOUND AND (
        NEW.collection IS DISTINCT FROM intent.operation_collection OR
        NEW.id IS DISTINCT FROM intent.operation_id OR
        NEW.session_id IS DISTINCT FROM intent.session_id OR
        NEW.value->>'operation_id' IS DISTINCT FROM intent.operation_id
    ) THEN RAISE EXCEPTION 'invalid dispatched operation identity' USING ERRCODE='23514'; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER dispatched_operation_guard BEFORE UPDATE ON records
FOR EACH ROW EXECUTE FUNCTION guard_dispatched_operation();
CREATE FUNCTION register_dispatch() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p jsonb;
BEGIN
    SELECT policy INTO p FROM repository_metadata WHERE singleton;
    IF NEW.collection=p->>'operation_collection' AND
       NEW.value->>'status' IN ('pending','running') THEN
        INSERT INTO dispatch_outbox(operation_collection,operation_id,session_id)
        VALUES(NEW.collection,NEW.id,NEW.session_id) ON CONFLICT DO NOTHING;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER operation_dispatch AFTER INSERT ON records
FOR EACH ROW EXECUTE FUNCTION register_dispatch();
INSERT INTO dispatch_outbox(operation_collection,operation_id,session_id)
SELECT collection,id,session_id FROM records
WHERE collection=(SELECT policy->>'operation_collection' FROM repository_metadata)
AND value->>'status' IN ('pending','running');
UPDATE repository_metadata SET version=2 WHERE singleton;
