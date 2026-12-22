DROP DATABASE IF EXISTS ignore_update_only_columns;
CREATE DATABASE ignore_update_only_columns;
USE ignore_update_only_columns;

CREATE TABLE user_a (
  id INT PRIMARY KEY,
  email VARCHAR(128) NOT NULL,
  name VARCHAR(128),
  version INT,
  updated_at INT,
  UNIQUE KEY uk_email (email)
);

CREATE TABLE user_b (
  id INT PRIMARY KEY,
  email VARCHAR(128) NOT NULL,
  name VARCHAR(128),
  lower_email VARCHAR(128) AS (LOWER(email)) VIRTUAL,
  version INT,
  updated_at INT,
  normalized_email VARCHAR(128) AS (TRIM(lower_email)) VIRTUAL,
  UNIQUE KEY uk_email (normalized_email)
);

INSERT INTO user_a VALUES
  (1, 'a@example.com', 'Alice', 1, 10),
  (2, 'b@example.com', 'Bob', 1, 10),
  (3, 'c@example.com', 'Carol', 1, 10),
  (4, 'd@example.com', 'Dave', 1, 10),
  (5, 'e@example.com', 'Eve', 1, 10);

INSERT INTO user_b (id, email, name, version, updated_at) VALUES
  (1, 'user-b-a@example.com', 'User B Alice', 1, 10),
  (2, 'user-b-b@example.com', 'User B Bob', 1, 10);

UPDATE user_a SET version = 2, updated_at = 20 WHERE id = 1;
UPDATE user_b SET version = 2, updated_at = 20 WHERE id = 1;
UPDATE user_b SET email = 'User-B-Updated@example.com' WHERE id = 2;

UPDATE user_a SET name = 'Bob updated', version = 2 WHERE id = 2;
UPDATE user_a SET id = 30, version = 2 WHERE id = 3;
UPDATE user_a SET email = 'd-updated@example.com', version = 2 WHERE id = 4;

INSERT INTO user_a VALUES (6, 'f@example.com', 'Frank', 1, 10);
DELETE FROM user_a WHERE id = 5;

CREATE TABLE t_loss (
  id INT PRIMARY KEY,
  v INT AS (id + 1) VIRTUAL,
  amount INT,
  version INT
);
INSERT INTO t_loss (id, amount, version) VALUES (1, 100, 1);
UPDATE t_loss SET amount = 9999 WHERE id = 1;

CREATE TABLE t_crash (
  id INT PRIMARY KEY,
  v INT AS (id + 1) VIRTUAL,
  name VARCHAR(32),
  version INT
);
INSERT INTO t_crash (id, name, version) VALUES (1, 'alice', 1);
UPDATE t_crash SET version = 2 WHERE id = 1;

CREATE TABLE users_expr_uk (
  id INT PRIMARY KEY,
  email VARCHAR(128) NOT NULL,
  version INT,
  UNIQUE KEY uk_lower_email ((LOWER(email)))
);
INSERT INTO users_expr_uk VALUES (1, 'a@example.com', 1);
UPDATE users_expr_uk SET email = 'b@example.com', version = 2 WHERE id = 1;
UPDATE users_expr_uk SET version = 3 WHERE id = 1;

CREATE TABLE tags_uk (
  id INT PRIMARY KEY,
  tags JSON,
  version INT,
  UNIQUE KEY uk_tags ((CAST(tags AS SIGNED ARRAY)))
);
INSERT INTO tags_uk VALUES (1, '[1]', 1);
UPDATE tags_uk SET tags = '[2]', version = 2 WHERE id = 1;
UPDATE tags_uk SET version = 3 WHERE id = 1;

CREATE TABLE json_events (
  id INT PRIMARY KEY,
  payload JSON,
  version INT,
  payload_type VARCHAR(32) AS (JSON_TYPE(payload)) VIRTUAL,
  UNIQUE KEY uk_payload_type (payload_type)
);

INSERT INTO json_events (id, payload, version) VALUES (1, '1', 1);
UPDATE json_events SET payload = '1.0', version = 2 WHERE id = 1;
UPDATE json_events SET version = 3 WHERE id = 1;

CREATE TABLE set_events (
  id INT PRIMARY KEY,
  s SET('', 'x'),
  k INT AS (CAST(s AS UNSIGNED)) VIRTUAL,
  version INT,
  amount INT,
  UNIQUE KEY uk (k)
);
INSERT INTO set_events (id, s, version, amount) VALUES (1, 0, 1, 100);
UPDATE set_events SET s = 1, version = 2 WHERE id = 1;
UPDATE set_events SET version = 3 WHERE id = 1;

CREATE TABLE vector_events (
  id INT PRIMARY KEY,
  v VECTOR(1),
  k VARCHAR(32) AS (VEC_AS_TEXT(v)) VIRTUAL,
  version INT,
  amount INT,
  UNIQUE KEY uk (k)
);
INSERT INTO vector_events (id, v, version, amount) VALUES (1, '[0]', 1, 100);
UPDATE vector_events SET v = '[-0]', version = 2 WHERE id = 1;
UPDATE vector_events SET version = 3 WHERE id = 1;

CREATE TABLE partial_uk (
  id INT PRIMARY KEY,
  x INT,
  v INT AS (x + 1) VIRTUAL,
  is_active INT,
  amount INT,
  UNIQUE KEY uk (v) WHERE is_active = 1
);
INSERT INTO partial_uk (id, x, is_active, amount) VALUES (1, 7, 1, 100);
-- Row 1 must release the unique key before row 2 can reuse it.
UPDATE partial_uk SET is_active = 0 WHERE id = 1;
INSERT INTO partial_uk (id, x, is_active, amount) VALUES (2, 7, 1, 100);

CREATE TABLE finish_mark (id INT PRIMARY KEY);
