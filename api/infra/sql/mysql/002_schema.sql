CREATE TABLE IF NOT EXISTS `jobworkerp_server` (
    `id` BIGINT NOT NULL PRIMARY KEY,
    `name` TEXT NOT NULL,
    `host` TEXT NOT NULL,
    `port` TEXT NOT NULL,
    `ssl_enabled` TINYINT UNSIGNED NOT NULL,
    `description` TEXT,
    `enabled` TINYINT UNSIGNED NOT NULL,
    `created_at` BIGINT NOT NULL,
    `updated_at` BIGINT NOT NULL,
    -- Index definitions
    UNIQUE KEY `uk_jobworkerp_server_name` (`name`(255)),
    INDEX `idx_jobworkerp_server_enabled` (`enabled`),
    INDEX `idx_jobworkerp_server_created_at` (`created_at`),
    INDEX `idx_jobworkerp_server_updated_at` (`updated_at`),
    INDEX `idx_jobworkerp_server_enabled_created` (`enabled`, `created_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS `worker_result_handler` (
    `id` BIGINT NOT NULL PRIMARY KEY,
    `name` TEXT NOT NULL,
    `listen_jobworkerp_server_id` BIGINT NOT NULL,
    `listen_worker_name` TEXT NOT NULL,
    `process_jobworkerp_server_id` BIGINT NOT NULL,
    `workflow_url` TEXT NOT NULL,
    `channel` TEXT,
    `enabled` TINYINT UNSIGNED NOT NULL,
    `description` TEXT,
    `args` TEXT DEFAULT NULL,
    `worker_name` VARCHAR(255) DEFAULT NULL,
    `using` VARCHAR(255) DEFAULT NULL,
    `created_at` BIGINT NOT NULL,
    `updated_at` BIGINT NOT NULL,
    -- Index definitions
    UNIQUE KEY `uk_worker_result_handler_name` (`name`(255)),
    INDEX `idx_worker_result_handler_enabled` (`enabled`),
    INDEX `idx_worker_result_handler_listen_server_id` (`listen_jobworkerp_server_id`),
    INDEX `idx_worker_result_handler_process_server_id` (`process_jobworkerp_server_id`),
    INDEX `idx_worker_result_handler_listen_worker_name` (`listen_worker_name`(255)),
    INDEX `idx_worker_result_handler_created_at` (`created_at`),
    INDEX `idx_worker_result_handler_updated_at` (`updated_at`),
    INDEX `idx_worker_result_handler_enabled_created` (`enabled`, `created_at`),
    INDEX `idx_worker_result_handler_servers_enabled` (`listen_jobworkerp_server_id`, `process_jobworkerp_server_id`, `enabled`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS `cron_scheduler` (
    `id` BIGINT NOT NULL PRIMARY KEY,
    `name` TEXT NOT NULL,
    `jobworkerp_server_id` BIGINT NOT NULL,
    `workflow_url` TEXT NOT NULL,
    `channel` TEXT,
    `crontab` TEXT NOT NULL,
    `enabled` TINYINT UNSIGNED NOT NULL,
    `description` TEXT,
    `args` TEXT DEFAULT NULL,
    `worker_name` VARCHAR(255) DEFAULT NULL,
    `using` VARCHAR(255) DEFAULT NULL,
    `job_timeout_sec` BIGINT DEFAULT NULL,
    `created_at` BIGINT NOT NULL,
    `updated_at` BIGINT NOT NULL,
    -- Index definitions
    UNIQUE KEY `uk_cron_scheduler_name` (`name`(255)),
    INDEX `idx_cron_scheduler_enabled` (`enabled`),
    INDEX `idx_cron_scheduler_jobworkerp_server_id` (`jobworkerp_server_id`),
    INDEX `idx_cron_scheduler_created_at` (`created_at`),
    INDEX `idx_cron_scheduler_updated_at` (`updated_at`),
    INDEX `idx_cron_scheduler_enabled_created` (`enabled`, `created_at`),
    INDEX `idx_cron_scheduler_server_enabled` (`jobworkerp_server_id`, `enabled`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- The jobworkerp servers each cron scheduler runs on (the only place the
-- targets are read from; cron_scheduler.jobworkerp_server_id holds the first).
CREATE TABLE IF NOT EXISTS `cron_scheduler_server` (
    `cron_scheduler_id` BIGINT NOT NULL,
    `jobworkerp_server_id` BIGINT NOT NULL,
    `position` INT NOT NULL,
    PRIMARY KEY (`cron_scheduler_id`, `jobworkerp_server_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS `slack_event_handler` (
    -- Basic information
    `id` BIGINT NOT NULL PRIMARY KEY,
    `name` TEXT NOT NULL,
    `description` TEXT,
    `enabled` TINYINT UNSIGNED NOT NULL DEFAULT 1,

    -- Common event conditions
    `slack_channel_id` TEXT,

    -- Message event conditions
    `message_pattern` TEXT,
    `mention_required` TINYINT UNSIGNED DEFAULT 0,

    -- Reaction event conditions
    `reaction_names` TEXT,
    `reaction_operation` TEXT,
    `reaction_user_filter` TEXT,

    -- Workflow execution settings
    `jobworkerp_server_id` BIGINT NOT NULL,
    `workflow_url` TEXT NOT NULL,
    `channel` TEXT,
    `timeout_sec` INTEGER NOT NULL DEFAULT 3600,
    `args` TEXT,
    `worker_name` VARCHAR(255) DEFAULT NULL,
    `using` VARCHAR(255) DEFAULT NULL,

    -- Metadata
    `created_at` BIGINT NOT NULL,
    `updated_at` BIGINT NOT NULL,

    -- Index definitions
    UNIQUE KEY `uk_slack_event_handler_name` (`name`(255)),
    INDEX `idx_slack_event_handler_enabled` (`enabled`),
    INDEX `idx_slack_event_handler_jobworkerp_server_id` (`jobworkerp_server_id`),
    INDEX `idx_slack_event_handler_created_at` (`created_at`),
    INDEX `idx_slack_event_handler_updated_at` (`updated_at`),
    INDEX `idx_slack_event_handler_enabled_created` (`enabled`, `created_at`),
    INDEX `idx_slack_event_handler_server_enabled` (`jobworkerp_server_id`, `enabled`),
    INDEX `idx_slack_event_handler_channel_enabled` (`slack_channel_id`(255), `enabled`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS `execution_ref` (
    `id` BIGINT NOT NULL PRIMARY KEY,
    `source_type` INT NOT NULL,
    `source_id` BIGINT NOT NULL,
    `source_name` TEXT NOT NULL,
    `jobworkerp_server_id` BIGINT NOT NULL,
    `job_id` BIGINT DEFAULT NULL,
    `triggered_at` BIGINT NOT NULL,
    `trigger_context_json` TEXT DEFAULT NULL,
    `enqueue_error` TEXT DEFAULT NULL,
    `created_at` BIGINT NOT NULL,
    -- Terminal jobworkerp ResultStatus observed at execution time; NULL when not recorded
    -- (enqueue failure, or rows created before this column existed).
    `result_status` INT DEFAULT NULL,
    INDEX `idx_execution_ref_source` (`source_type`, `source_id`, `triggered_at`),
    INDEX `idx_execution_ref_job` (`jobworkerp_server_id`, `job_id`),
    INDEX `idx_execution_ref_triggered_at` (`triggered_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- jobworkerp servers that registered themselves, and the processes (registrars)
-- keeping them registered.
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
