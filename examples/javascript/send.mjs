const event = {
  event_id: "example_js",
  stream: "product_analytics",
  event_type: "checkout",
  schema_version: 1,
  timestamp: new Date().toISOString(),
  properties: { amount: 49.99 },
};
const response = await fetch(process.env.GATEWAY_URL + "/v1/events", {
  method: "POST",
  headers: {
    Authorization: "Bearer " + process.env.GATEWAY_TOKEN,
    "Content-Type": "application/json",
  },
  body: JSON.stringify(event),
});
console.log(response.status, await response.text());
if (!response.ok) process.exitCode = 1;
