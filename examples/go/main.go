package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"time"
)

func main() {
	event := map[string]any{"event_id": "example_go", "stream": "product_analytics", "event_type": "checkout", "schema_version": 1, "timestamp": time.Now().UTC().Format(time.RFC3339Nano), "properties": map[string]any{"amount": 49.99}}
	b, _ := json.Marshal(event)
	req, e := http.NewRequest("POST", os.Getenv("GATEWAY_URL")+"/v1/events", bytes.NewReader(b))
	if e != nil {
		panic(e)
	}
	req.Header.Set("Authorization", "Bearer "+os.Getenv("GATEWAY_TOKEN"))
	req.Header.Set("Content-Type", "application/json")
	client := http.Client{Timeout: 15 * time.Second}
	res, e := client.Do(req)
	if e != nil {
		panic(e)
	}
	defer res.Body.Close()
	fmt.Println(res.Status)
	if res.StatusCode != 200 {
		os.Exit(1)
	}
}
