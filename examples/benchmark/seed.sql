CREATE SCHEMA synth;
GRANT USAGE ON SCHEMA synth TO duckbridge_reader;
CREATE TABLE synth.input_100000 (
 id bigint NOT NULL, code integer NOT NULL, amount numeric(18,2),
 occurred timestamp, happened timestamptz, note text, ignored text
);
CREATE TABLE synth.input_1000000 (LIKE synth.input_100000);
INSERT INTO synth.input_1000000
SELECT i, i%101, CASE WHEN i%13<>0 THEN ((i-500000)*123.47)::numeric(18,2) END,
 CASE WHEN i%17<>0 THEN TIMESTAMP '2024-03-10 01:59:59.123456' + i * interval '1 microsecond' END,
 CASE WHEN i%19<>0 THEN TIMESTAMPTZ '2024-03-10 01:59:59.654321-05' + i * interval '1 microsecond' END,
 CASE WHEN i%11<>0 THEN left(repeat(md5(i::text), 5), 1+i%149) END,
 repeat('unprojected',5)
FROM generate_series(1,1000010) i;
INSERT INTO synth.input_100000 SELECT * FROM synth.input_1000000 WHERE id<=100010;
CREATE VIEW synth.selected_100000 AS SELECT * FROM synth.input_100000 WHERE id BETWEEN 1 AND 100000;
CREATE VIEW synth.selected_1000000 AS SELECT * FROM synth.input_1000000 WHERE id BETWEEN 1 AND 1000000;
GRANT SELECT ON ALL TABLES IN SCHEMA synth TO duckbridge_reader;
ANALYZE;
