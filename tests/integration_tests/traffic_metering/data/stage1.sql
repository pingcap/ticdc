CREATE DATABASE metering_it;

CREATE TABLE metering_it.t_exact (
    id      INT PRIMARY KEY,
    c_u64   BIGINT UNSIGNED,
    c_dbl   DOUBLE,
    c_date  DATE,
    c_dt    DATETIME,
    c_char  CHAR(8),
    c_bin   BINARY(6),
    c_vchar VARCHAR(64),
    c_vbin  VARBINARY(64),
    c_bit   BIT(16),
    c_enum  ENUM('alpha', 'beta'),
    c_set   SET('r', 'w', 'x'),
    c_virt  INT GENERATED ALWAYS AS (id + 1) VIRTUAL
);

CREATE TABLE metering_it.t_wide (
    id      INT PRIMARY KEY,
    tag     VARCHAR(16),
    payload TEXT
);

-- Row 1: 4+8+8+4+8 + CHAR(3) + BINARY(6) + VARCHAR(5) + VARBINARY(4) + BIT(2) + ENUM(5) + SET(3) + VIRTUAL(0) = 60 B
INSERT INTO metering_it.t_exact (id, c_u64, c_dbl, c_date, c_dt, c_char, c_bin, c_vchar, c_vbin, c_bit, c_enum, c_set)
VALUES (1, 100, 1.5, '2026-12-01', '2026-12-01 12:34:56', 'abc   ', 0x6162, 'hello', 0xdeadbeef, b'0000000100000010', 'alpha', 'r,x');

-- Row 2: 4 + 10*NULL(1) + BIT(0x05 -> 1) + VIRTUAL(0) = 15 B
INSERT INTO metering_it.t_exact (id, c_u64, c_dbl, c_date, c_dt, c_char, c_bin, c_vchar, c_vbin, c_bit, c_enum, c_set)
VALUES (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, b'0000000000000101', NULL, NULL);

-- Update Row 1: old(60) + new(62, 'world!!' len=7) = 122 B
UPDATE metering_it.t_exact SET c_vchar = 'world!!' WHERE id = 1;

-- Delete Row 2: old(15) = 15 B
DELETE FROM metering_it.t_exact WHERE id = 2;

-- Wide table insert: Full = 4 + 2 + 1024 = 1030 B; Filtered(!payload) = 4 + 2 = 6 B
INSERT INTO metering_it.t_wide VALUES (1, 's1', REPEAT('a', 1024));

-- Wide table update: Full = 1030 + (4 + 3 + 1024) = 2061 B; Filtered = 6 + (4 + 3) = 13 B
UPDATE metering_it.t_wide SET tag = 's1u', payload = REPEAT('b', 1024) WHERE id = 1;
