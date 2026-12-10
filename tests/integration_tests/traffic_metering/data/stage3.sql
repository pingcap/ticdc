-- Full = 4 + 2 + 256 = 262 B; Filtered(!payload) = 4 + 2 = 6 B
INSERT INTO metering_it.t_wide VALUES (3, 's3', REPEAT('d', 256));
