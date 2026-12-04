-- The jobworkerp servers each cron scheduler runs on. The only place the
-- targets are read from: cron_scheduler.jobworkerp_server_id only receives the
-- first target so that an older conductor still runs on one server.
--
-- Safe to run again. Only schedules without any target get one (their
-- cron_scheduler.jobworkerp_server_id), so existing lists never change.
-- Changes made while an older conductor ran are not carried over:
--   - schedules it created get a one-server list when this file runs again;
--   - schedules whose server it changed keep their previous list;
--   - rows of schedules it deleted stay, but are never read without the schedule.
CREATE TABLE IF NOT EXISTS `cron_scheduler_server` (
    `cron_scheduler_id` BIGINT NOT NULL,
    `jobworkerp_server_id` BIGINT NOT NULL,
    `position` INT NOT NULL,
    PRIMARY KEY (`cron_scheduler_id`, `jobworkerp_server_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

INSERT INTO `cron_scheduler_server` (`cron_scheduler_id`, `jobworkerp_server_id`, `position`)
SELECT c.`id`, c.`jobworkerp_server_id`, 0 FROM `cron_scheduler` c
WHERE NOT EXISTS (
    SELECT 1 FROM `cron_scheduler_server` s WHERE s.`cron_scheduler_id` = c.`id`
);
