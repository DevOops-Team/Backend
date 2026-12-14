BEGIN;
CREATE SCHEMA IF NOT EXISTS service_auth;
CREATE TABLE IF NOT EXISTS service_auth.users (
  username text PRIMARY KEY CHECK (username ~ '^[a-zA-Z0-9_.@-]{1,64}$'),
  password_hash text NOT NULL,
  role text NOT NULL DEFAULT 'user' CHECK (role IN ('user','operator')),
  disabled boolean NOT NULL DEFAULT false,
  failed_attempts integer NOT NULL DEFAULT 0,
  locked_until timestamptz,
  version bigint NOT NULL DEFAULT 1
);
CREATE TABLE IF NOT EXISTS service_auth.sessions (
  token_hash text PRIMARY KEY,
  username text NOT NULL REFERENCES service_auth.users(username) ON DELETE CASCADE,
  user_version bigint NOT NULL,
  expires_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS sessions_expiry ON service_auth.sessions(expires_at);

-- Existing deployments had an operator-only check. Administrative CLI only.
ALTER TABLE service_auth.users DROP CONSTRAINT IF EXISTS users_role_check;
ALTER TABLE service_auth.users ADD CONSTRAINT users_role_check CHECK (role IN ('user','operator'));
ALTER TABLE service_auth.users ALTER COLUMN role SET DEFAULT 'user';
ALTER TABLE service_auth.users ADD COLUMN IF NOT EXISTS permission text NOT NULL DEFAULT 'read';
ALTER TABLE service_auth.users ADD COLUMN IF NOT EXISTS is_root boolean NOT NULL DEFAULT false;
ALTER TABLE service_auth.users DROP CONSTRAINT IF EXISTS users_permission_check;
ALTER TABLE service_auth.users ADD CONSTRAINT users_permission_check CHECK(permission IN ('read','write','all'));
-- Only an already-provisioned operator admin is promoted. A public signup named
-- admin is never converted into a root account by a migration.
UPDATE service_auth.users SET is_root=true,permission='all',version=version+1
 WHERE username='admin' AND role='operator' AND NOT is_root AND NOT disabled;
ALTER TABLE service_auth.users DROP CONSTRAINT IF EXISTS users_root_check;
ALTER TABLE service_auth.users ADD CONSTRAINT users_root_check
 CHECK(NOT is_root OR (username='admin' AND role='operator' AND permission='all' AND NOT disabled));
CREATE TABLE IF NOT EXISTS service_auth.account_audit (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  actor text NOT NULL,
  target text NOT NULL,
  operation text NOT NULL CHECK(operation IN ('create','update')),
  prior jsonb,
  current_value jsonb NOT NULL,
  recorded_at timestamptz NOT NULL DEFAULT now()
);
COMMIT;

