#!/bin/sh
set -eu
curl --fail-with-body "$GATEWAY_URL/v1/events" \
  -H "Authorization: Bearer $GATEWAY_TOKEN" -H 'Content-Type: application/json' \
  -d '{"event_id":"example_curl","stream":"product_analytics","event_type":"checkout","schema_version":1,"timestamp":"'"$(date -u +%Y-%m-%dT%H:%M:%SZ)"'","properties":{"amount":49.99}}'
