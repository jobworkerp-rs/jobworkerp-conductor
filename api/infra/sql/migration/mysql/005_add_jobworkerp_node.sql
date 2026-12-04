-- jobworkerp servers that registered themselves, and the processes (registrars)
-- keeping them registered. Idempotent (CREATE TABLE IF NOT EXISTS).
CREATE TABLE IF NOT EXISTS `jobworkerp_node` (
    `jobworkerp_server_id` BIGINT NOT NULL PRIMARY KEY,
    `kind` INT NOT NULL,
    `version` TEXT NOT NULL,
    `created_at` BIGINT NOT NULL,
    `updated_at` BIGINT NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS `jobworkerp_node_registrar` (
    `jobworkerp_server_id` BIGINT NOT NULL,
    `registrar_id` VARCHAR(255) NOT NULL,
    `registered_at` BIGINT NOT NULL,
    `last_heartbeat_at` BIGINT NOT NULL,
    PRIMARY KEY (`jobworkerp_server_id`, `registrar_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
