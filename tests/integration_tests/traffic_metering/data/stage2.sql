-- Full = 4 + 2 + 512 = 518 B; Filtered(!payload) = 4 + 2 = 6 B
INSERT INTO metering_it.t_wide VALUES (2, 's2', REPEAT('c', 512));
