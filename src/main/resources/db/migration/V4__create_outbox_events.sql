CREATE TABLE `t_outbox_events`
(
    `id` bigint(20) NOT NULL AUTO_INCREMENT,
    `order_number` varchar(255) NOT NULL,
    `email` varchar(255) NOT NULL,
    `first_name` varchar(255),
    `last_name` varchar(255),
    `created_at` timestamp(6) NOT NULL,
    `published_at` timestamp(6) NULL,
    PRIMARY KEY (`id`),
    UNIQUE KEY `uk_outbox_order_number` (`order_number`),
    KEY `idx_outbox_unpublished` (`published_at`, `id`)
);
