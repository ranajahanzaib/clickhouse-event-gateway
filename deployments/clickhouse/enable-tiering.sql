-- Apply only after configuring and testing the hot_cold policy on the server.
ALTER TABLE events MODIFY SETTING storage_policy = 'hot_cold';
ALTER TABLE events MODIFY TTL
 toDateTime(timestamp) + INTERVAL 14 DAY TO VOLUME 'cold',
 toDateTime(timestamp) + INTERVAL 365 DAY DELETE;
