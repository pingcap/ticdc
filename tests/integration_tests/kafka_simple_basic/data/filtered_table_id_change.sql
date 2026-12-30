-- 1. REMOVE PARTITIONING (partitioned -> non-partitioned)
CREATE TABLE test.filtered_remove_part (id INT PRIMARY KEY, v INT NOT NULL)
    PARTITION BY HASH(id) PARTITIONS 4;
INSERT INTO test.filtered_remove_part VALUES (1, 10);
UPDATE test.filtered_remove_part SET v = 20 WHERE id = 1;
ALTER TABLE test.filtered_remove_part REMOVE PARTITIONING;
UPDATE test.filtered_remove_part SET v = 30 WHERE id = 1;
RENAME TABLE test.filtered_remove_part TO test.filtered_remove_part_done;

-- 2. ALTER TABLE ... PARTITION BY (non-partitioned -> partitioned)
CREATE TABLE test.filtered_add_part (id INT PRIMARY KEY, v INT NOT NULL);
INSERT INTO test.filtered_add_part VALUES (1, 10);
UPDATE test.filtered_add_part SET v = 20 WHERE id = 1;
ALTER TABLE test.filtered_add_part PARTITION BY HASH(id) PARTITIONS 4;
UPDATE test.filtered_add_part SET v = 30 WHERE id = 1;
RENAME TABLE test.filtered_add_part TO test.filtered_add_part_done;

-- 3. REORGANIZE PARTITION (reallocated partition IDs)
CREATE TABLE test.filtered_reorg_part (id INT PRIMARY KEY, v INT NOT NULL)
    PARTITION BY RANGE (id) (
        PARTITION p0 VALUES LESS THAN (10),
        PARTITION p1 VALUES LESS THAN (20)
    );
INSERT INTO test.filtered_reorg_part VALUES (1, 10);
UPDATE test.filtered_reorg_part SET v = 20 WHERE id = 1;
ALTER TABLE test.filtered_reorg_part REORGANIZE PARTITION p0 INTO (
    PARTITION p0a VALUES LESS THAN (5),
    PARTITION p0b VALUES LESS THAN (10)
);
UPDATE test.filtered_reorg_part SET v = 30 WHERE id = 1;
RENAME TABLE test.filtered_reorg_part TO test.filtered_reorg_part_done;

-- 4. TRUNCATE TABLE (new table ID)
CREATE TABLE test.filtered_trunc_table (id INT PRIMARY KEY, v INT NOT NULL);
INSERT INTO test.filtered_trunc_table VALUES (1, 10);
DELETE FROM test.filtered_trunc_table WHERE id = 1;
TRUNCATE TABLE test.filtered_trunc_table;
INSERT INTO test.filtered_trunc_table VALUES (1, 30);
RENAME TABLE test.filtered_trunc_table TO test.filtered_trunc_table_done;

-- 5. TRUNCATE PARTITION (new partition ID)
CREATE TABLE test.filtered_trunc_part (id INT PRIMARY KEY, v INT NOT NULL)
    PARTITION BY RANGE (id) (
        PARTITION p0 VALUES LESS THAN (10),
        PARTITION p1 VALUES LESS THAN (20)
    );
INSERT INTO test.filtered_trunc_part VALUES (1, 10);
DELETE FROM test.filtered_trunc_part WHERE id = 1;
ALTER TABLE test.filtered_trunc_part TRUNCATE PARTITION p0;
INSERT INTO test.filtered_trunc_part VALUES (1, 30);
RENAME TABLE test.filtered_trunc_part TO test.filtered_trunc_part_done;

-- 6. EXCHANGE PARTITION (partition and normal table swap physical IDs)
CREATE TABLE test.filtered_exchange_part (id INT PRIMARY KEY, v INT NOT NULL)
    PARTITION BY RANGE (id) (
        PARTITION p0 VALUES LESS THAN (10),
        PARTITION p1 VALUES LESS THAN (20)
    );
CREATE TABLE test.filtered_exchange_normal (id INT PRIMARY KEY, v INT NOT NULL);
INSERT INTO test.filtered_exchange_part VALUES (1, 10);
DELETE FROM test.filtered_exchange_part WHERE id = 1;
INSERT INTO test.filtered_exchange_normal VALUES (1, 10);
DELETE FROM test.filtered_exchange_normal WHERE id = 1;
ALTER TABLE test.filtered_exchange_part EXCHANGE PARTITION p0 WITH TABLE test.filtered_exchange_normal;
INSERT INTO test.filtered_exchange_part VALUES (1, 30);
INSERT INTO test.filtered_exchange_normal VALUES (1, 40);
RENAME TABLE test.filtered_exchange_part TO test.filtered_exchange_part_done;
RENAME TABLE test.filtered_exchange_normal TO test.filtered_exchange_normal_done;
