-- Requested initial operator; never resets an existing account.
INSERT INTO service_auth.users(username,password_hash,role,permission,is_root) VALUES ('admin','$2y$12$xbSIzXmQi7sV2BJv7ZwPQ.9QlwuiLwLbwCVr0HDNwmXjNhzph.N9q','operator','all',true) ON CONFLICT(username) DO NOTHING;
