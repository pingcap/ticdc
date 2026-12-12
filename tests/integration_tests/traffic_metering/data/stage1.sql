CREATE DATABASE metering_it;

CREATE TABLE metering_it.t_wide (
    id      INT PRIMARY KEY,
    tag     VARCHAR(16),
    payload TEXT
);

-- Insert row 1: Full = 4 + 2 + 1024 = 1030 B; Filtered(!payload) = 4 + 2 = 6 B
INSERT INTO metering_it.t_wide VALUES (1, 's1', REPEAT('a', 1024));

-- Insert row 2 (with NULL): Full = 4 + 1 + 3 = 8 B; Filtered(!payload) = 4 + 1 = 5 B
INSERT INTO metering_it.t_wide VALUES (2, NULL, 'tmp');

-- Update row 1: Full = 1030 + (4 + 3 + 1024) = 2061 B; Filtered = 6 + (4 + 3) = 13 B
UPDATE metering_it.t_wide SET tag = 's1u', payload = REPEAT('b', 1024) WHERE id = 1;

-- Delete row 2: Full = 8 B; Filtered = 5 B
DELETE FROM metering_it.t_wide WHERE id = 2;
