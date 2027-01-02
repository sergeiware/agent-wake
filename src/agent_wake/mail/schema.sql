-- Run by a superuser, connected to the database "mail". Rerun to upgrade.
BEGIN;

DO $bootstrap$ BEGIN
IF to_regclass('mail.hosts') IS NULL THEN
CREATE ROLE mail_owner NOLOGIN;
CREATE ROLE mail_host NOLOGIN;            -- every host login is a member of this role

REVOKE ALL ON DATABASE mail FROM PUBLIC;
GRANT CONNECT ON DATABASE mail TO mail_host;
REVOKE ALL ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA mail AUTHORIZATION mail_owner;
GRANT USAGE ON SCHEMA mail TO mail_host;
SET LOCAL ROLE mail_owner;

CREATE TABLE mail.hosts (
    host         text PRIMARY KEY CHECK (host ~ '^[a-z0-9][a-z0-9-]{0,56}$'),
    login        name NOT NULL UNIQUE,
    sleeps       boolean NOT NULL DEFAULT false,      -- a laptop
    late_after   interval NOT NULL DEFAULT '5 minutes',
    connected_at timestamptz                          -- when its receiver last connected
);

-- The host of the login that is connected. session_user cannot be changed by SET ROLE.
CREATE FUNCTION mail.my_host() RETURNS text
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = '' AS
$$ SELECT host FROM mail.hosts WHERE login = session_user $$;

CREATE TABLE mail.sessions (
    host       text NOT NULL DEFAULT mail.my_host() REFERENCES mail.hosts,
    name       text NOT NULL CHECK (name ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$'),
    client     text NOT NULL CHECK (client ~ '^[a-z0-9-]{1,32}$'),
    state      text NOT NULL CHECK (state IN ('up', 'down', 'retired')),
    started_at timestamptz NOT NULL,
    PRIMARY KEY (host, name)
);

CREATE TABLE mail.messages (
    id           uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    seq          bigint GENERATED ALWAYS AS IDENTITY,
    from_host    text NOT NULL DEFAULT mail.my_host() REFERENCES mail.hosts,
    from_name    text NOT NULL CHECK (from_name ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$'),
    origin       text CHECK (origin ~ '^[A-Za-z0-9._-]{1,128}@[A-Za-z0-9._-]{1,128}$'),
    to_host      text NOT NULL,
    to_name      text NOT NULL,
    subject      text NOT NULL CHECK (char_length(subject) BETWEEN 1 AND 200
                                      AND subject !~ '[[:cntrl:]]'),
    body         text NOT NULL CHECK (octet_length(body) <= 65536),
    reply_to     uuid,
    is_work      boolean NOT NULL DEFAULT false,
    created_at   timestamptz NOT NULL DEFAULT now(),
    attempts     integer NOT NULL DEFAULT 0,
    attempted_at timestamptz,
    queued_at    timestamptz,              -- waiting in a session that is busy; null otherwise
    last_error   text,
    delivered_at timestamptz,
    finished_at  timestamptz,
    result       text,
    FOREIGN KEY (to_host, to_name) REFERENCES mail.sessions (host, name),
    CHECK (finished_at IS NULL OR delivered_at IS NOT NULL OR result IS NOT NULL)
);
CREATE INDEX messages_waiting ON mail.messages (to_host, seq)
    WHERE delivered_at IS NULL AND finished_at IS NULL;
CREATE INDEX messages_to ON mail.messages (to_host, to_name, seq);
CREATE INDEX messages_from ON mail.messages (from_host, from_name, seq);

-- Refuse mail to a retired session, then ring the receiving host. The lock makes a send
-- and a retire wait for each other. The bell carries no content: any login in this
-- database can listen on any channel.
CREATE FUNCTION mail.on_message() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = '' AS $$
DECLARE
    found_state text;
BEGIN
    SELECT s.state INTO found_state FROM mail.sessions s
        WHERE s.host = NEW.to_host AND s.name = NEW.to_name FOR SHARE;
    IF found_state = 'retired' THEN
        RAISE EXCEPTION 'session %@% is retired', NEW.to_name, NEW.to_host
            USING ERRCODE = 'check_violation';
    END IF;
    PERFORM pg_notify('mail_' || NEW.to_host, '');
    RETURN NULL;
END $$;
CREATE TRIGGER on_message AFTER INSERT ON mail.messages
    FOR EACH ROW EXECUTE FUNCTION mail.on_message();

-- One row per host. Ages and session names, never content.
-- waiting: the session runs and has not got the mail.
-- held: the session is stopped, or busy with the mail in its queue, or the laptop sleeps.
CREATE FUNCTION mail.health()
RETURNS TABLE (host text, receiver boolean, waiting_seconds integer, waiting_for text,
               held_seconds integer, held_for text, late boolean)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = '' AS $$
    WITH hosts AS (
        SELECT h.*, EXISTS (SELECT FROM pg_catalog.pg_stat_activity a
                            WHERE a.usename = h.login AND a.datname = current_database()
                              AND a.application_name = 'agent-wake-receiver') AS receiver
        FROM mail.hosts h
    ), mail AS (
        SELECT h.host, m.to_name,
               s.state = 'down' OR m.queued_at IS NOT NULL
                   OR (h.sleeps AND NOT h.receiver) AS held,
               now() - m.created_at AS age,
               now() - greatest(m.created_at, s.started_at,
                                CASE WHEN h.sleeps THEN h.connected_at END) AS waited
        FROM mail.messages m
        JOIN hosts h ON h.host = m.to_host
        JOIN mail.sessions s ON s.host = m.to_host AND s.name = m.to_name
        WHERE m.delivered_at IS NULL AND m.finished_at IS NULL
    )
    SELECT h.host, h.receiver,
           coalesce(extract(epoch FROM max(x.waited) FILTER (WHERE NOT x.held)), 0)::integer,
           (array_agg(x.to_name ORDER BY x.waited DESC) FILTER (WHERE NOT x.held))[1],
           coalesce(extract(epoch FROM max(x.age) FILTER (WHERE x.held)), 0)::integer,
           (array_agg(x.to_name ORDER BY x.age DESC) FILTER (WHERE x.held))[1],
           coalesce(max(x.waited) FILTER (WHERE NOT x.held) > h.late_after, false)
               OR coalesce(max(x.age) > interval '24 hours', false)
               OR (NOT h.receiver AND NOT h.sleeps)
    FROM hosts h LEFT JOIN mail x ON x.host = h.host
    GROUP BY h.host, h.receiver, h.sleeps, h.late_after
$$;

ALTER TABLE mail.hosts    ENABLE ROW LEVEL SECURITY;   -- no policy: no host login reads it
ALTER TABLE mail.sessions ENABLE ROW LEVEL SECURITY;
ALTER TABLE mail.messages ENABLE ROW LEVEL SECURITY;

-- Every host sees which sessions exist. A host writes only its own sessions.
CREATE POLICY sessions_read  ON mail.sessions FOR SELECT TO mail_host USING (true);
CREATE POLICY sessions_add   ON mail.sessions FOR INSERT TO mail_host
    WITH CHECK (host = (SELECT mail.my_host()));
CREATE POLICY sessions_edit  ON mail.sessions FOR UPDATE TO mail_host
    USING (host = (SELECT mail.my_host())) WITH CHECK (host = (SELECT mail.my_host()));

-- A host reads the mail it receives and the mail it sent. Only the receiver marks it.
CREATE POLICY messages_read  ON mail.messages FOR SELECT TO mail_host
    USING (to_host = (SELECT mail.my_host()) OR from_host = (SELECT mail.my_host()));
CREATE POLICY messages_send  ON mail.messages FOR INSERT TO mail_host
    WITH CHECK (from_host = (SELECT mail.my_host()));
CREATE POLICY messages_mark  ON mail.messages FOR UPDATE TO mail_host
    USING (to_host = (SELECT mail.my_host())) WITH CHECK (to_host = (SELECT mail.my_host()));

REVOKE ALL ON ALL FUNCTIONS IN SCHEMA mail FROM PUBLIC;
GRANT EXECUTE ON FUNCTION mail.my_host(), mail.health() TO mail_host;
GRANT SELECT ON mail.sessions, mail.messages TO mail_host;
GRANT INSERT (name, client, state, started_at), UPDATE (client, state, started_at)
    ON mail.sessions TO mail_host;
-- from_host and the times cannot be supplied by a sender. Sent text cannot be changed.
GRANT INSERT (id, from_name, origin, to_host, to_name, subject, body, reply_to, is_work)
    ON mail.messages TO mail_host;
GRANT UPDATE (attempts, attempted_at, queued_at, last_error, delivered_at, finished_at, result)
    ON mail.messages TO mail_host;
END IF;
END $bootstrap$;
SET LOCAL ROLE mail_owner;
ALTER TABLE mail.hosts ADD COLUMN IF NOT EXISTS last_seen timestamptz;

CREATE OR REPLACE FUNCTION mail.receiver_connected() RETURNS void
LANGUAGE sql SECURITY DEFINER SET search_path = ''
AS $$ UPDATE mail.hosts SET connected_at = now(), last_seen = now() WHERE login = session_user $$;
CREATE OR REPLACE FUNCTION mail.receiver_seen() RETURNS void
LANGUAGE sql SECURITY DEFINER SET search_path = ''
AS $$ UPDATE mail.hosts SET last_seen = now() WHERE login = session_user $$;

-- Hosts already see all session rows. Add only the activity timestamp from hosts.
CREATE OR REPLACE VIEW mail.session_status AS
    SELECT s.host, s.name, s.client, s.state, s.started_at, h.last_seen
    FROM mail.sessions s JOIN mail.hosts h ON h.host = s.host;

REVOKE ALL ON FUNCTION mail.receiver_connected(), mail.receiver_seen() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION mail.receiver_connected(), mail.receiver_seen() TO mail_host;
GRANT SELECT ON mail.session_status TO mail_host;
CREATE OR REPLACE FUNCTION mail.claim_receiver() RETURNS boolean LANGUAGE sql SECURITY DEFINER
SET search_path = '' AS $$ SELECT pg_try_advisory_lock(hashtextextended('agent-wake-receiver ' || mail.my_host(), 0)) $$;
CREATE OR REPLACE FUNCTION mail.try_named_lock(name text) RETURNS boolean LANGUAGE sql SECURITY DEFINER
SET search_path = '' AS $$ SELECT pg_try_advisory_lock(hashtext('agent-wake-host ' || mail.my_host()), hashtext(name)) $$;
CREATE OR REPLACE FUNCTION mail.named_xact_lock(name text) RETURNS void LANGUAGE sql SECURITY DEFINER
SET search_path = '' AS $$ SELECT pg_advisory_xact_lock(hashtext('agent-wake-named'), hashtext(name)) $$;
CREATE OR REPLACE FUNCTION mail.claim_exchange(far_group text) RETURNS void LANGUAGE sql SECURITY DEFINER
SET search_path = '' AS $$ SELECT pg_advisory_lock(hashtextextended('agent-wake-exchange ' || far_group, 0)) $$;
REVOKE ALL ON FUNCTION mail.claim_receiver(), mail.try_named_lock, mail.named_xact_lock, mail.claim_exchange FROM PUBLIC;
GRANT EXECUTE ON FUNCTION mail.claim_receiver(), mail.try_named_lock, mail.named_xact_lock, mail.claim_exchange TO mail_host;

-- A lock is taken only through the functions above, so no login can take another's key.
RESET ROLE;
DO $locks$
DECLARE taker regprocedure;
BEGIN
    FOR taker IN
        SELECT oid FROM pg_proc
        WHERE pronamespace = 'pg_catalog'::regnamespace
          AND proname ~ '^pg_(try_)?advisory_(xact_)?lock'
    LOOP
        EXECUTE format('REVOKE EXECUTE ON FUNCTION %s FROM PUBLIC', taker);
        EXECUTE format('GRANT EXECUTE ON FUNCTION %s TO mail_owner', taker);
        IF has_function_privilege('mail_host', taker, 'EXECUTE') THEN
            RAISE EXCEPTION '% is still open to hosts: run schema.sql as a superuser', taker;
        END IF;
    END LOOP;
END $locks$;
COMMIT;
