-- Plugin installation: the plugins wanted on each server and the operations.
-- Safe to run again.

-- The plugins wanted on each jobworkerp server: written when an install is
-- accepted and removed when an uninstall is accepted, whatever the outcome.
CREATE TABLE IF NOT EXISTS `jobworkerp_server_plugin` (
    `jobworkerp_server_id` BIGINT NOT NULL,
    `plugin_id` VARCHAR(64) NOT NULL,
    `version` VARCHAR(64) NOT NULL,
    `variant` VARCHAR(64) NOT NULL,
    `updated_at` BIGINT NOT NULL,
    PRIMARY KEY (`jobworkerp_server_id`, `plugin_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Each install and uninstall of a plugin on a server. `active` is 1 while the
-- operation is pending or running and NULL after: the unique key lets only one
-- unfinished operation exist per server and plugin. `owner` is the instance id
-- of the conductor process carrying it out.
CREATE TABLE IF NOT EXISTS `plugin_operation` (
    `id` BIGINT NOT NULL PRIMARY KEY,
    `jobworkerp_server_id` BIGINT NOT NULL,
    `plugin_id` VARCHAR(64) NOT NULL,
    `action` INT NOT NULL,
    `version` VARCHAR(64) DEFAULT NULL,
    `variant` VARCHAR(64) DEFAULT NULL,
    `status` INT NOT NULL,
    `phase` INT DEFAULT NULL,
    `bytes_done` BIGINT NOT NULL DEFAULT 0,
    `bytes_total` BIGINT DEFAULT NULL,
    `source` INT NOT NULL,
    `sha256` VARCHAR(64) DEFAULT NULL,
    `previous_version` VARCHAR(64) DEFAULT NULL,
    `runner_id` BIGINT DEFAULT NULL,
    `error_code` VARCHAR(64) DEFAULT NULL,
    `error_details` TEXT DEFAULT NULL,
    `error` TEXT DEFAULT NULL,
    `outcome_uncertain` BOOLEAN NOT NULL DEFAULT FALSE,
    `active` TINYINT DEFAULT NULL,
    `owner` VARCHAR(32) NOT NULL,
    `created_at` BIGINT NOT NULL,
    `updated_at` BIGINT NOT NULL,
    `finished_at` BIGINT DEFAULT NULL,
    UNIQUE KEY `plugin_operation_active` (`jobworkerp_server_id`, `plugin_id`, `active`),
    KEY `plugin_operation_server_plugin` (`jobworkerp_server_id`, `plugin_id`, `created_at`),
    -- The upkeep of each conductor process: its own unfinished operations, and
    -- the unfinished ones nobody updated for a while.
    KEY `plugin_operation_owner` (`owner`, `active`),
    KEY `plugin_operation_stale` (`active`, `updated_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
