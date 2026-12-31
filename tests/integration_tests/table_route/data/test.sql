-- Test mixed DDL and DML operations for table route.
DROP DATABASE IF EXISTS source_db;
DROP DATABASE IF EXISTS source_extra_db;
CREATE DATABASE source_db;
CREATE DATABASE source_extra_db;
USE source_db;

-- ============================================
-- DDL: CREATE TABLE with initial DML
-- ============================================
CREATE TABLE users (
    id INT PRIMARY KEY,
    name VARCHAR(100),
    email VARCHAR(100)
);

CREATE TABLE orders (
    id INT PRIMARY KEY,
    user_id INT,
    amount DECIMAL(10, 2)
);

INSERT INTO users VALUES (1, 'Alice', 'alice@example.com');
INSERT INTO users VALUES (2, 'Bob', 'bob@example.com');

INSERT INTO orders VALUES (1, 1, 100.00);
INSERT INTO orders VALUES (2, 2, 200.00);

-- ============================================
-- DML: INSERT more data
-- ============================================
INSERT INTO users VALUES (3, 'Charlie', 'charlie@example.com');
INSERT INTO orders VALUES (3, 3, 300.00);

-- ============================================
-- DML: UPDATE data
-- ============================================
UPDATE users SET email = 'alice_updated@example.com' WHERE id = 1;
UPDATE orders SET amount = 150.00 WHERE id = 1;

-- ============================================
-- DML: DELETE data
-- ============================================
DELETE FROM orders WHERE id = 2;

-- ============================================
-- DDL: ALTER TABLE ADD COLUMN
-- ============================================
ALTER TABLE users ADD COLUMN created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP;

-- ============================================
-- DDL: CREATE TABLE (new table should be routed)
-- ============================================
CREATE TABLE products (
    id INT PRIMARY KEY,
    name VARCHAR(100),
    price DECIMAL(10, 2)
);

-- Widget starts at 29.99 (>= 15.00), so DELETE WHERE price < 15.00 won't affect it
-- unless the UPDATE (price = 12.99) is applied first
INSERT INTO products VALUES (1, 'Widget', 29.99);
INSERT INTO products VALUES (2, 'Gadget', 19.99);

-- ============================================
-- DDL: CREATE TABLE LIKE
-- ============================================
CREATE TABLE products_backup LIKE products;

INSERT INTO products_backup VALUES (1, 'Widget', 29.99);

-- ============================================
-- DDL: ALTER TABLE DROP COLUMN
-- ============================================
ALTER TABLE users DROP COLUMN created_at;

-- ============================================
-- DDL: ALTER TABLE ADD INDEX
-- ============================================
ALTER TABLE orders ADD INDEX idx_user_id (user_id);

-- ============================================
-- DDL: CROSS DATABASE
-- ============================================
-- The case-sensitive route for source_db.* must also apply to this LIKE source.
CREATE TABLE `source_extra_db`.`external_users` LIKE `SOURCE_DB`.`Users`;
INSERT INTO `source_extra_db`.`external_users`
    SELECT `id`, `name`, `email` FROM `source_db`.`users` WHERE `id` <= 2;
UPDATE `source_extra_db`.`external_users` SET `email` = 'external_alice@example.com' WHERE `id` = 1;

-- The referenced table `users` is unqualified. It must be resolved with the
-- session default schema `source_db`, not the explicit target table schema
-- `source_extra_db`.
CREATE TABLE `source_extra_db`.`external_users_from_default` LIKE `users`;
INSERT INTO `source_extra_db`.`external_users_from_default`
    SELECT `id`, `name`, `email` FROM `source_db`.`users` WHERE `id` IN (1, 3);
UPDATE `source_extra_db`.`external_users_from_default` SET `email` = 'default_charlie@example.com' WHERE `id` = 3;

-- The view target is in `source_extra_db`, but the unqualified source table
-- must be resolved from the session default schema `source_db`.
CREATE VIEW `source_extra_db`.`users_view_from_default` AS
    SELECT `id`, `name`, `email` FROM `users` WHERE `id` <= 2;

-- TiDB stores the FROM table as `source_db`.`orders`, but keeps the table
-- qualifier `orders`.`id` unless CDC normalizes it before table routing.
CREATE VIEW `source_extra_db`.`orders_column_view_from_default` AS
    SELECT `orders`.`id`, `orders`.`amount` FROM `orders` WHERE `orders`.`id` IN (1, 3);

-- Correlated columns must resolve through the outer SELECT scope.
CREATE VIEW `source_extra_db`.`correlated_users_view` AS
    SELECT `users`.`id` FROM `users`
    WHERE EXISTS (
        SELECT 1 FROM `orders` WHERE `orders`.`user_id` = `users`.`id`
    );

-- Aliases are the range variable, so correlated references must keep them.
CREATE VIEW `source_extra_db`.`aliased_correlated_view` AS
    SELECT `u`.`id` FROM `users` AS `u`
    WHERE EXISTS (
        SELECT 1 FROM `orders` AS `o` WHERE `o`.`user_id` = `u`.`id`
    );

-- A correlated reference two SELECTs out must still follow the outer table.
CREATE VIEW `source_extra_db`.`nested_correlated_view` AS
    SELECT `users`.`id` FROM `users`
    WHERE EXISTS (
        SELECT 1 FROM `orders` AS `o1`
        WHERE `o1`.`user_id` = `users`.`id`
          AND EXISTS (
              SELECT 1 FROM `orders` AS `o2` WHERE `o2`.`id` = `o1`.`id`
          )
    );

CREATE TABLE `source_db`.`cross_move_source` (
    id INT PRIMARY KEY,
    value VARCHAR(50)
);
INSERT INTO `source_db`.`cross_move_source` VALUES (1, 'move_source');
RENAME TABLE `source_db`.`cross_move_source` TO `source_extra_db`.`cross_move_target`;
INSERT INTO `source_extra_db`.`cross_move_target` VALUES (2, 'move_target');

-- ============================================
-- DDL: RENAME TABLE
-- ============================================
CREATE TABLE temp_table (
    id INT PRIMARY KEY,
    value VARCHAR(50)
);
INSERT INTO temp_table VALUES (1, 'test');

RENAME TABLE temp_table TO renamed_table;

-- Verify renamed table works with DML
INSERT INTO renamed_table VALUES (2, 'test2');
UPDATE renamed_table SET value = 'updated' WHERE id = 1;

-- ============================================
-- DDL: RENAME TABLE with multiple table pairs
-- ============================================
CREATE TABLE multi_rename_a (
    id INT PRIMARY KEY,
    value VARCHAR(50)
);
CREATE TABLE multi_rename_b (
    id INT PRIMARY KEY,
    value VARCHAR(50)
);
INSERT INTO multi_rename_a VALUES (1, 'a');
INSERT INTO multi_rename_b VALUES (1, 'b');

RENAME TABLE multi_rename_a TO multi_rename_a_new, multi_rename_b TO multi_rename_b_new;

INSERT INTO multi_rename_a_new VALUES (2, 'a2');
UPDATE multi_rename_b_new SET value = 'b2' WHERE id = 1;

-- ============================================
-- DDL: CREATE VIEW and DROP VIEW
-- ============================================
CREATE VIEW `source_db`.`user_order_view` AS
    SELECT `u`.`id`, `u`.`name`, `o`.`amount`
    FROM `source_db`.`users` AS `u`
    JOIN `source_db`.`orders` AS `o` ON `u`.`id` = `o`.`user_id`;

CREATE VIEW `source_db`.`transient_view` AS
    SELECT `id`, `name` FROM `source_db`.`users`;

DROP VIEW `source_db`.`transient_view`;

-- CTE references must retain their names while the underlying users table is routed.
CREATE VIEW source_db.cte_view AS
    WITH selected_users AS (SELECT id FROM users WHERE id <= 2)
    SELECT id FROM selected_users;

-- The CTE shadows the real orders table, whose rows differ from users.
CREATE VIEW source_db.cte_shadow_view AS
    WITH orders AS (SELECT id FROM users WHERE id <= 2)
    SELECT id FROM orders;

-- SQL identifier case must not affect the case-sensitive routing matcher.
CREATE VIEW source_db.case_qualified_view AS
    SELECT SOURCE_DB.ORDERS.id FROM source_db.orders;
CREATE VIEW source_db.case_table_view AS
    SELECT ORDERS.id FROM source_db.orders;
CREATE VIEW source_db.case_wildcard_view AS
    SELECT SOURCE_DB.ORDERS.* FROM source_db.orders;
-- FROM spelling must resolve to the same metadata name used for DML routing.
CREATE VIEW source_db.case_from_view AS
    SELECT ORDERS.id FROM SOURCE_DB.ORDERS;
CREATE VIEW source_db.case_view_dependency AS
    SELECT CASE_FROM_VIEW.id FROM SOURCE_DB.CASE_FROM_VIEW;

-- Same-named tables with different rows make a lost correlation observable.
CREATE TABLE source_extra_db.users (id INT PRIMARY KEY);
INSERT INTO source_extra_db.users VALUES (1), (3);
-- The CTE definition sees the true outer users, not its consumer's FROM.
CREATE VIEW source_db.cte_scope_view AS
    SELECT users.id FROM source_db.users
    WHERE EXISTS (
        WITH c AS (SELECT users.id AS id)
        SELECT 1 FROM source_extra_db.users JOIN c ON c.id = source_extra_db.users.id
    );
-- A non-lateral derived table has the same consumer-scope boundary.
CREATE VIEW source_db.derived_scope_view AS
    SELECT users.id FROM source_db.users
    WHERE EXISTS (
        SELECT 1 FROM source_extra_db.users
        JOIN (SELECT users.id AS id) AS c ON c.id = source_extra_db.users.id
    );
-- LATERAL sees preceding FROM items.
CREATE VIEW source_db.lateral_scope_view AS
    SELECT users.id FROM source_db.users
    WHERE EXISTS (
        SELECT 1 FROM source_extra_db.users
        JOIN LATERAL (SELECT users.id AS id) AS c ON c.id = source_extra_db.users.id
        WHERE c.id = source_db.users.id
    );
-- A later FROM item must not shadow the true outer users inside LATERAL.
CREATE VIEW source_db.lateral_forward_scope_view AS
    SELECT users.id FROM source_db.users
    WHERE EXISTS (
        SELECT 1 FROM source_extra_db.users AS u
        JOIN LATERAL (SELECT users.id AS id) AS c ON c.id = u.id
        JOIN source_extra_db.users ON source_extra_db.users.id = c.id
    );

-- ============================================
-- DDL: PARTITION TABLE
-- ============================================
CREATE TABLE partitioned_events (
    id INT,
    bucket INT NOT NULL,
    value VARCHAR(50),
    PRIMARY KEY (id, bucket)
) PARTITION BY RANGE (bucket) (
    PARTITION p0 VALUES LESS THAN (10),
    PARTITION p1 VALUES LESS THAN (20)
);

INSERT INTO partitioned_events VALUES (1, 5, 'p0');
INSERT INTO partitioned_events VALUES (2, 15, 'p1');
ALTER TABLE partitioned_events ADD PARTITION (PARTITION p2 VALUES LESS THAN (30));
INSERT INTO partitioned_events VALUES (3, 25, 'p2');
ALTER TABLE partitioned_events TRUNCATE PARTITION p0;
INSERT INTO partitioned_events VALUES (4, 6, 'p0_after_truncate');
ALTER TABLE partitioned_events DROP PARTITION p1;
INSERT INTO partitioned_events VALUES (5, 26, 'p2_more');

-- Partitioned CREATE TABLE ... LIKE with an unqualified source table should
-- resolve the LIKE source from `source_db`, not from `source_extra_db`.
CREATE TABLE `source_extra_db`.`partitioned_events_like_from_default` LIKE `partitioned_events`;
INSERT INTO `source_extra_db`.`partitioned_events_like_from_default` VALUES (6, 6, 'like_p0');
INSERT INTO `source_extra_db`.`partitioned_events_like_from_default` VALUES (7, 27, 'like_p2');

-- ============================================
-- DDL: TRUNCATE TABLE
-- ============================================
CREATE TABLE truncate_test (
    id INT PRIMARY KEY,
    data VARCHAR(100)
);
INSERT INTO truncate_test VALUES (1, 'will be truncated');
INSERT INTO truncate_test VALUES (2, 'also truncated');

TRUNCATE TABLE truncate_test;

-- Insert new data after truncate
INSERT INTO truncate_test VALUES (10, 'after truncate');

-- ============================================
-- DDL: DROP TABLE
-- ============================================
CREATE TABLE to_be_dropped (
    id INT PRIMARY KEY
);
INSERT INTO to_be_dropped VALUES (1);

DROP TABLE to_be_dropped;

-- ============================================
-- Mixed operations on existing tables
-- ============================================
-- More inserts
INSERT INTO users VALUES (4, 'Diana', 'diana@example.com');
INSERT INTO users VALUES (5, 'Eve', 'eve@example.com');

-- Batch update
UPDATE users SET name = CONCAT(name, '_v2') WHERE id IN (3, 4);

-- More deletes
DELETE FROM users WHERE id = 5;

-- Update with multiple columns
UPDATE products SET name = 'Super Widget', price = 12.99 WHERE id = 1;

-- Delete with condition
DELETE FROM products WHERE price < 15.00;

-- Prepare both sides of EXCHANGE PARTITION. The MySQL case waits for the
-- initial sync-diff before executing exchange_partition.sql.
CREATE TABLE source_db.exchange_partitioned (
    id INT PRIMARY KEY,
    note VARCHAR(64)
) PARTITION BY RANGE (id) (
    PARTITION p0 VALUES LESS THAN (100),
    PARTITION p1 VALUES LESS THAN MAXVALUE
);
CREATE TABLE source_extra_db.exchange_normal (
    id INT PRIMARY KEY,
    note VARCHAR(64)
);
INSERT INTO source_db.exchange_partitioned VALUES (1, 'partition_before');
INSERT INTO source_extra_db.exchange_normal VALUES (2, 'normal_before');

-- ============================================
-- Create finish marker table
-- ============================================
CREATE TABLE finish_mark (id INT PRIMARY KEY);
INSERT INTO finish_mark VALUES (1);
