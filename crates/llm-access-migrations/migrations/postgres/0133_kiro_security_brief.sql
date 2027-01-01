-- Record accepted evidence in the same transaction as the underlying change.
-- Repeated catalog reads, rotation claims and individual model cooldowns do
-- not produce an event. Never copy credentials, free-form errors or prompts.
SET LOCAL lock_timeout = '2s';

CREATE TABLE llm_kiro_security_events (
    id BIGSERIAL PRIMARY KEY,
    account_name TEXT NOT NULL REFERENCES llm_kiro_accounts(account_name)
        ON UPDATE CASCADE ON DELETE CASCADE,
    identity_digest TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN (
        'auth_invalid', 'auth_warning', 'auth_recovered', 'suspended',
        'claude_lost', 'claude_recovered', 'claude_restricted', 'claude_first_missing'
    )),
    previous_state TEXT,
    state TEXT NOT NULL,
    previous_at_ms BIGINT,
    observed_at_ms BIGINT NOT NULL,
    source TEXT NOT NULL,
    baseline BOOLEAN NOT NULL DEFAULT FALSE
);
CREATE INDEX llm_kiro_security_by_time
    ON llm_kiro_security_events (observed_at_ms DESC, id DESC) WHERE NOT baseline;
CREATE INDEX llm_kiro_security_by_account
    ON llm_kiro_security_events (account_name, identity_digest, observed_at_ms DESC, id DESC);

CREATE FUNCTION llm_kiro_catalog_state(snapshot JSONB) RETURNS TEXT
LANGUAGE SQL IMMUTABLE STRICT AS $$
    SELECT CASE
        WHEN COALESCE(snapshot->>'model_count', '') !~ '^[1-9][0-9]*$'
          OR jsonb_typeof(snapshot->'claude') IS DISTINCT FROM 'object' THEN NULL
        WHEN snapshot->'claude' = '{}'::jsonb THEN 'absent'
        WHEN EXISTS (SELECT 1 FROM jsonb_each(snapshot->'claude') WHERE value = 'true'::jsonb)
            THEN 'available'
        ELSE 'restricted'
    END
$$;

CREATE FUNCTION llm_kiro_record_catalog_change() RETURNS trigger
LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
DECLARE
    prior JSONB;
    before_state TEXT;
    after_state TEXT;
    origin TEXT;
    change_kind TEXT;
BEGIN
    IF NEW.latest IS NULL OR NEW.latest->>'at_ms' IS NULL THEN RETURN NEW; END IF;
    IF TG_OP = 'UPDATE' THEN
        prior := OLD.latest;
        IF prior IS NOT NULL AND (
            (NEW.latest->>'at_ms')::bigint <= (prior->>'at_ms')::bigint
            OR prior->>'scope_digest' IS DISTINCT FROM NEW.latest->>'scope_digest'
        ) THEN RETURN NEW; END IF;
    END IF;
    before_state := llm_kiro_catalog_state(prior);
    after_state := llm_kiro_catalog_state(NEW.latest);
    IF after_state IS NULL OR before_state = after_state THEN RETURN NEW; END IF;
    change_kind := CASE
        WHEN before_state IS NULL AND after_state = 'absent' THEN 'claude_first_missing'
        WHEN before_state IS NULL THEN NULL
        WHEN after_state = 'absent' THEN 'claude_lost'
        WHEN after_state = 'available' THEN 'claude_recovered'
        ELSE 'claude_restricted' END;
    IF change_kind IS NULL THEN RETURN NEW; END IF;
    origin := NEW.latest->>'observed_via';
    INSERT INTO llm_kiro_security_events
        (account_name, identity_digest, kind, previous_state, state,
         previous_at_ms, observed_at_ms, source)
    VALUES (NEW.account_name, NEW.identity_digest, change_kind, before_state, after_state,
        (prior->>'at_ms')::bigint, (NEW.latest->>'at_ms')::bigint,
        CASE WHEN origin IN ('request', 'nightly', 'manual') THEN origin ELSE 'catalog' END);
    RETURN NEW;
END
$$;
CREATE TRIGGER llm_kiro_catalog_changed AFTER INSERT OR UPDATE OF latest
    ON llm_kiro_claude_history FOR EACH ROW EXECUTE FUNCTION llm_kiro_record_catalog_change();

-- Account and status writers both lock the owning account before accepting
-- an update. Keep the last confirmed problem through manual re-enabling until
-- a real successful token exchange or authenticated balance check arrives.
CREATE FUNCTION llm_kiro_auth_subject(uid TEXT, account TEXT, label TEXT) RETURNS TEXT
LANGUAGE SQL IMMUTABLE AS $$
    SELECT encode(sha256(convert_to(COALESCE('uid:' || NULLIF(uid,''),
        'id:' || NULLIF(account,''), 'name:' || label), 'UTF8')), 'hex')
$$;

CREATE FUNCTION llm_kiro_auth_signal(reason TEXT, detail TEXT) RETURNS TEXT
LANGUAGE SQL IMMUTABLE AS $$
    SELECT CASE
        WHEN reason = 'TEMPORARILY_SUSPENDED' THEN 'suspended'
        WHEN reason = 'invalid_refresh_token' THEN 'auth_invalid'
        WHEN detail ~* '\m401\M|\munauthorized\M' THEN 'auth_warning'
        ELSE NULL END
$$;

CREATE FUNCTION llm_kiro_record_auth_change() RETURNS trigger
LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
DECLARE
    subject TEXT;
    signal TEXT;
    origin TEXT;
    stamp BIGINT;
    prior_state TEXT;
    prior_time BIGINT;
BEGIN
    IF TG_TABLE_NAME = 'llm_kiro_accounts' THEN
        subject := llm_kiro_auth_subject(NEW.user_id, NEW.account_id, NEW.account_name);
        IF NEW.status <> 'active' THEN
            signal := llm_kiro_auth_signal(COALESCE(NEW.auth_json->>'disabledReason',
                NEW.auth_json->>'disabled_reason'), NEW.last_error);
            stamp := NEW.updated_at_ms;
            origin := CASE signal WHEN 'suspended' THEN 'upstream'
                       WHEN 'auth_invalid' THEN 'refresh' ELSE 'account' END;
        ELSIF TG_OP = 'UPDATE' AND NEW.status = 'active' AND NEW.last_error IS NULL
          AND NEW.last_refresh_at_ms > COALESCE(OLD.last_refresh_at_ms, 0)
          AND OLD.status = 'active' THEN
            signal := 'verified';
            stamp := NEW.last_refresh_at_ms;
            origin := 'refresh';
        END IF;
    ELSE
        IF NEW.status IN ('error','degraded') THEN
            signal := llm_kiro_auth_signal(NULL, COALESCE(NEW.last_error, NEW.cache_json->>'error_message'));
        ELSIF NEW.status = 'ready' AND NEW.last_error IS NULL
          AND NEW.cache_json->>'last_success_at' = NEW.refreshed_at_ms::text THEN
            signal := 'verified';
        END IF;
        IF signal IS NULL THEN RETURN NEW; END IF;
        SELECT llm_kiro_auth_subject(user_id, account_id, account_name) INTO subject
        FROM llm_kiro_accounts WHERE account_name = NEW.account_name AND status = 'active'
          AND updated_at_ms <= NEW.refreshed_at_ms;
        stamp := NEW.refreshed_at_ms;
        origin := 'balance';
    END IF;
    IF subject IS NULL OR signal IS NULL OR stamp IS NULL THEN RETURN NEW; END IF;
    SELECT state, observed_at_ms INTO prior_state, prior_time
    FROM llm_kiro_security_events
    WHERE account_name = NEW.account_name AND identity_digest = subject
      AND kind IN ('auth_invalid', 'auth_warning', 'auth_recovered', 'suspended')
    ORDER BY observed_at_ms DESC, id DESC LIMIT 1;
    IF prior_time > stamp OR prior_state = signal
      OR (prior_time = stamp AND NOT (prior_state = 'auth_warning'
        AND signal IN ('auth_invalid','suspended')))
      OR (prior_state IS NULL AND signal = 'verified')
      OR (prior_state IN ('auth_invalid','suspended') AND signal = 'auth_warning')
    THEN RETURN NEW; END IF;
    INSERT INTO llm_kiro_security_events
        (account_name, identity_digest, kind, previous_state, state,
         previous_at_ms, observed_at_ms, source, baseline)
    VALUES (NEW.account_name, subject,
        CASE WHEN signal = 'verified' THEN 'auth_recovered' ELSE signal END,
        prior_state, signal, prior_time, stamp, origin,
        TG_TABLE_NAME = 'llm_kiro_accounts' AND TG_OP = 'INSERT');
    RETURN NEW;
END
$$;
CREATE TRIGGER llm_kiro_auth_changed AFTER INSERT OR UPDATE OF status, auth_json, last_refresh_at_ms, last_error
    ON llm_kiro_accounts FOR EACH ROW EXECUTE FUNCTION llm_kiro_record_auth_change();
CREATE TRIGGER llm_kiro_balance_auth_changed AFTER INSERT OR UPDATE OF refreshed_at_ms
    ON llm_kiro_status_cache FOR EACH ROW EXECUTE FUNCTION llm_kiro_record_auth_change();

-- A pre-existing failure is a baseline, never an incident on installation
-- day. Its eventual recovery is still observable.
INSERT INTO llm_kiro_security_events
    (account_name, identity_digest, kind, state, observed_at_ms, source, baseline)
SELECT account_name, llm_kiro_auth_subject(user_id, account_id, account_name),
    signal, signal, stamp, 'baseline', TRUE
FROM (
    SELECT a.account_name, a.user_id, a.account_id,
        CASE WHEN a.status = 'active' THEN s.refreshed_at_ms ELSE a.updated_at_ms END AS stamp,
        CASE WHEN a.status <> 'active' THEN llm_kiro_auth_signal(
            COALESCE(a.auth_json->>'disabledReason', a.auth_json->>'disabled_reason'), a.last_error)
        WHEN s.status IN ('error','degraded') THEN llm_kiro_auth_signal(NULL,
            COALESCE(s.last_error, s.cache_json->>'error_message')) END AS signal
    FROM llm_kiro_accounts a LEFT JOIN llm_kiro_status_cache s USING(account_name)
) AS existing WHERE signal IS NOT NULL;
