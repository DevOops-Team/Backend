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
COMMIT;

