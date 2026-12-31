CREATE DATABASE debezium_drop_index;
USE debezium_drop_index;

CREATE TABLE drop_index (
    id INT PRIMARY KEY,
    a INT,
    b INT,
    KEY idx_a (a),
    KEY idx_b (b)
);

DROP INDEX idx_a ON drop_index;
ALTER TABLE drop_index DROP INDEX idx_b;

INSERT INTO drop_index VALUES (1, 1, 1);
