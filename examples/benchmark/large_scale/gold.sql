SELECT event_day, segment, channel, status, count(*) AS events,
       count(DISTINCT business_key) AS businesses, sum(amount) AS amount,
       CAST(sum(length(payload)) AS BIGINT) AS payload_chars
FROM enriched
GROUP BY event_day, segment, channel, status
