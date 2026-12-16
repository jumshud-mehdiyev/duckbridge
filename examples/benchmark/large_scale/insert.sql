INSERT INTO events (event_no, event_id, business_id, recipient_id, channel_id, status_id,
                    event_day, event_at, changed_at, amount, payload)
SELECT i, md5('event:' || i)::uuid, md5('business:' || (i %% 250000))::uuid,
       CASE WHEN i %% 10 < 8 THEN 1 + i %% 500 ELSE 1 + (i * 17) %% 50000 END,
       CASE WHEN i %% 10 < 7 THEN 0 ELSE 1 + i %% 2 END,
       CASE WHEN i %% 13 = 0 THEN 2 ELSE i %% 2 END,
       CASE WHEN i > %(historical)s THEN %(recent)s::date
            ELSE date '2021-01-01' + (i %% 1096)::integer END,
       CASE WHEN i > %(historical)s THEN %(recent)s::timestamptz
            ELSE timestamptz '2021-01-01 00:00:00+00' + (i %% 1096) * interval '1 day'
                 + (i %% 86400) * interval '1 second' END,
       %(changed)s,
       CASE WHEN i %% 17 <> 0 THEN (i %% 100000) * 0.13 END,
       CASE WHEN i %% 23 <> 0 THEN left(repeat(md5('payload:' || i), 6), (1 + i %% 160)::integer) END
FROM generate_series(%(first)s::bigint, %(last)s::bigint) i
