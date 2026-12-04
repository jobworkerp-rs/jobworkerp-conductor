-- The jobworkerp servers each cron scheduler runs on. The only place the
-- targets are read from: cron_scheduler.jobworkerp_server_id only receives the
-- first target so that an older conductor still runs on one server.
CREATE TABLE IF NOT EXISTS `cron_scheduler_server` (
    `cron_scheduler_id` BIGINT NOT NULL,
    `jobworkerp_server_id` BIGINT NOT NULL,
    `position` INT NOT NULL,
    PRIMARY KEY (`cron_scheduler_id`, `jobworkerp_server_id`)
);

INSERT INTO `cron_scheduler_server` (`cron_scheduler_id`, `jobworkerp_server_id`, `position`)
SELECT c.`id`, c.`jobworkerp_server_id`, 0 FROM `cron_scheduler` c
WHERE NOT EXISTS (
    SELECT 1 FROM `cron_scheduler_server` s WHERE s.`cron_scheduler_id` = c.`id`
);
