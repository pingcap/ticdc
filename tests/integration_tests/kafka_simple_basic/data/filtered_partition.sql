CREATE TABLE test.filtered_partition (id INT PRIMARY KEY, v INT NOT NULL)
    PARTITION BY HASH(id) PARTITIONS 4;
INSERT INTO test.filtered_partition VALUES (1, 10);
UPDATE test.filtered_partition SET v = 20 WHERE id = 1;
ALTER TABLE test.filtered_partition REMOVE PARTITIONING;
UPDATE test.filtered_partition SET v = 30 WHERE id = 1;
RENAME TABLE test.filtered_partition TO test.filtered_partition_done;
