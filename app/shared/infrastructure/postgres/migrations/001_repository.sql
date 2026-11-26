CREATE TABLE repository_metadata (
    singleton boolean PRIMARY KEY CHECK (singleton),
    version integer NOT NULL,
    policy jsonb NOT NULL
);
CREATE TABLE records (
    collection text COLLATE "C" NOT NULL,
    id text COLLATE "C" NOT NULL,
    session_id text COLLATE "C",
    revision bigint NOT NULL CHECK (revision >= 0),
    immutable boolean NOT NULL,
    value jsonb NOT NULL,
    PRIMARY KEY (collection,id),
    CHECK (revision = COALESCE((value->>'revision')::bigint,0)),
    CHECK (session_id IS NOT DISTINCT FROM value->>'session_id')
);
CREATE INDEX session_records ON records(collection,session_id,id);
CREATE TABLE commands (
    namespace text COLLATE "C" NOT NULL,
    request_id text COLLATE "C" NOT NULL,
    fingerprint text NOT NULL CHECK (length(fingerprint)=64),
    intent jsonb NOT NULL,
    outcome jsonb NOT NULL,
    PRIMARY KEY(namespace,request_id)
);
CREATE TABLE artifact_generations (
    artifact_id text COLLATE "C" PRIMARY KEY,
    reference jsonb NOT NULL,
    generation text NOT NULL
);
CREATE FUNCTION guard_record() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p jsonb;
BEGIN
    SELECT policy INTO p FROM repository_metadata WHERE singleton;
    IF TG_OP <> 'INSERT' AND OLD.immutable THEN
        RAISE EXCEPTION 'immutable record' USING ERRCODE='23514';
    END IF;
    IF TG_OP = 'DELETE' THEN RETURN OLD; END IF;
    IF TG_OP = 'UPDATE' AND
       (NEW.revision <> OLD.revision + 1 OR NEW.id <> OLD.id OR NEW.collection <> OLD.collection) THEN
        RAISE EXCEPTION 'invalid revision or identity' USING ERRCODE='23514';
    END IF;
    IF (p->'immutable_collections') ? NEW.collection THEN NEW.immutable := true; END IF;
    IF NEW.collection = p->>'operation_collection' AND NOT EXISTS (
        SELECT 1 FROM records WHERE collection=p->>'session_collection' AND id=NEW.session_id
    ) THEN
        RAISE EXCEPTION 'missing session' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER record_guard BEFORE INSERT OR UPDATE OR DELETE ON records
FOR EACH ROW EXECUTE FUNCTION guard_record();
CREATE FUNCTION forbid_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'immutable ledger' USING ERRCODE='23514'; END $$;
CREATE TRIGGER command_guard BEFORE UPDATE OR DELETE ON commands
FOR EACH ROW EXECUTE FUNCTION forbid_change();
CREATE TRIGGER generation_guard BEFORE UPDATE OR DELETE ON artifact_generations
FOR EACH ROW EXECUTE FUNCTION forbid_change();
