import datetime
import json
import os
import urllib.request

event = {"event_id": "example_python", "stream": "product_analytics", "event_type": "checkout",
         "schema_version": 1, "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat(),
         "properties": {"amount": 49.99}}
request = urllib.request.Request(os.environ["GATEWAY_URL"] + "/v1/events",
    data=json.dumps(event).encode(), headers={"Authorization": "Bearer " + os.environ["GATEWAY_TOKEN"],
    "Content-Type": "application/json"}, method="POST")
with urllib.request.urlopen(request, timeout=15) as response:
    print(response.status, response.read().decode())
