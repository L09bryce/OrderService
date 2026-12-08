ALTER TABLE `t_outbox_events`
    ADD COLUMN `event_id` varchar(36) NULL;

UPDATE `t_outbox_events`
SET `event_id` = UUID()
WHERE `event_id` IS NULL;

ALTER TABLE `t_outbox_events`
    MODIFY COLUMN `event_id` varchar(36) NOT NULL,
    ADD UNIQUE KEY `uk_outbox_event_id` (`event_id`);
