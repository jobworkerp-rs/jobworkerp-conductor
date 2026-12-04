-- jobworkerp servers that registered themselves, and the processes (registrars)
-- keeping them registered. Kept apart from jobworkerp_server because heartbeats
-- update them often, while a jobworkerp_server change reloads every handler.
CREATE TABLE IF NOT EXISTS `jobworkerp_node` (
    `jobworkerp_server_id` BIGINT NOT NULL PRIMARY KEY,
    `kind` INT NOT NULL,
    `version` TEXT NOT NULL,
    `created_at` BIGINT NOT NULL,
    `updated_at` BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS `jobworkerp_node_registrar` (
    `jobworkerp_server_id` BIGINT NOT NULL,
    `registrar_id` TEXT NOT NULL,
    `registered_at` BIGINT NOT NULL,
    `last_heartbeat_at` BIGINT NOT NULL,
    PRIMARY KEY (`jobworkerp_server_id`, `registrar_id`)
);
