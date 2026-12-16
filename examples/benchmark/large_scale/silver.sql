SELECT e.event_no, e.event_key, e.business_key, e.recipient_id, e.channel_id, e.status_id,
       e.event_day, e.event_at, e.changed_at, e.amount, e.payload,
       o.segment, c.label AS channel, s.label AS status
FROM events e
JOIN recipients r ON e.recipient_id = r.recipient_id
JOIN organizations o ON r.org_id = o.org_id
JOIN channels c ON e.channel_id = c.channel_id
JOIN statuses s ON e.status_id = s.status_id
