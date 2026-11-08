package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
)

type command struct {
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments"`
}
type toolDefinition struct {
	Name        string `json:"name"`
	Description string `json:"description"`
	InputSchema any    `json:"inputSchema"`
}

func objectSchema(properties map[string]any, required ...string) map[string]any {
	schema := map[string]any{"type": "object", "properties": properties, "additionalProperties": false}
	if len(required) > 0 {
		schema["required"] = required
	}
	return schema
}
func toolDefinitions() []toolDefinition {
	stringType := map[string]any{"type": "string"}
	integerType := map[string]any{"type": "integer"}
	rangeType := objectSchema(map[string]any{"min": integerType, "max": integerType}, "min", "max")
	return []toolDefinition{
		{"snapshot", "Read node, link, workload and delivery statistics.", objectSchema(map[string]any{})},
		{"create_node", "Create a virtual syncengine node. Defaults: 1 address, 100000 target leaves, 64..1024 byte message bodies, 60..300 second TTL. Seeds preload fake blobs by hexadecimal stream prefix. address_prefix_seed_count preloads that many blobs per distinct first address-stream nibble.", objectSchema(map[string]any{"name": stringType, "addresses": integerType, "address_prefix_seed_count": integerType, "target_leaves": integerType, "size": rangeType, "ttl": rangeType, "seeds": map[string]any{"type": "array", "items": objectSchema(map[string]any{"prefix": stringType, "count": integerType}, "prefix", "count")}})},
		{"delete_node", "Delete a node, its links and associated sending jobs.", objectSchema(map[string]any{"node": stringType}, "node")},
		{"connect", "Connect two nodes bidirectionally, or disconnect them with enabled=false.", objectSchema(map[string]any{"a": stringType, "b": stringType, "enabled": map[string]any{"type": "boolean"}}, "a", "b", "enabled")},
		{"set_latency", "Set the simulated duration of every subsequent RPC in milliseconds.", objectSchema(map[string]any{"latency_ms": integerType}, "latency_ms")},
		{"send_message", "Publish one fake message to an address returned by snapshot.", objectSchema(map[string]any{"from": stringType, "to": stringType}, "from", "to")},
		{"add_job", "Schedule recurring messages. every_ms >= 10; each node supplies size and TTL ranges.", objectSchema(map[string]any{"from": stringType, "to": stringType, "every_ms": integerType}, "from", "to", "every_ms")},
		{"delete_job", "Stop a recurring message job.", objectSchema(map[string]any{"id": integerType}, "id")},
	}
}
func decodeJSON(data []byte, target any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return fmt.Errorf("expected one JSON value")
	}
	return nil
}
func (m *manager) execute(c command) (any, error) {
	if len(c.Arguments) == 0 {
		c.Arguments = json.RawMessage(`{}`)
	}
	// Required fields are checked here before typed decoding; numeric zero and
	// false remain meaningful values at the command boundary.
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(c.Arguments, &fields); err != nil || fields == nil {
		return nil, fmt.Errorf("arguments must be an object")
	}
	found := false
	for _, tool := range toolDefinitions() {
		if tool.Name == c.Name {
			found = true
			if required, ok := tool.InputSchema.(map[string]any)["required"].([]string); ok {
				for _, key := range required {
					if value, ok := fields[key]; !ok || bytes.Equal(value, []byte("null")) {
						return nil, fmt.Errorf("missing argument %s", key)
					}
				}
			}
			break
		}
	}
	if !found {
		return nil, fmt.Errorf("unknown command %q", c.Name)
	}
	switch c.Name {
	case "snapshot":
		if err := decodeJSON(c.Arguments, &struct{}{}); err != nil {
			return nil, err
		}
		return m.snapshot(), nil
	case "create_node":
		args := nodeConfig{Addresses: 1, Size: intRange{64, 1024}, TTL: intRange{60, 300}, TargetLeaves: 100000}
		if err := decodeJSON(c.Arguments, &args); err != nil {
			return nil, err
		}
		id, err := m.createNode(args)
		return map[string]any{"id": id}, err
	case "delete_node":
		var args struct {
			Node nodeID `json:"node"`
		}
		if err := decodeJSON(c.Arguments, &args); err != nil {
			return nil, err
		}
		return map[string]bool{"ok": true}, m.deleteNode(args.Node)
	case "connect":
		var args struct {
			A       nodeID `json:"a"`
			B       nodeID `json:"b"`
			Enabled bool   `json:"enabled"`
		}
		if err := decodeJSON(c.Arguments, &args); err != nil {
			return nil, err
		}
		return map[string]bool{"ok": true}, m.connect(args.A, args.B, args.Enabled)
	case "set_latency":
		var args struct {
			MS int `json:"latency_ms"`
		}
		if err := decodeJSON(c.Arguments, &args); err != nil {
			return nil, err
		}
		return map[string]bool{"ok": true}, m.setLatency(args.MS)
	case "send_message":
		var args struct {
			From nodeID `json:"from"`
			To   string `json:"to"`
		}
		if err := decodeJSON(c.Arguments, &args); err != nil {
			return nil, err
		}
		id, err := m.send(args.From, args.To)
		return map[string]string{"blob_id": id.Hex()}, err
	case "add_job":
		var args struct {
			From    nodeID `json:"from"`
			To      string `json:"to"`
			EveryMS int    `json:"every_ms"`
		}
		if err := decodeJSON(c.Arguments, &args); err != nil {
			return nil, err
		}
		id, err := m.addJob(args.From, args.To, args.EveryMS)
		return map[string]any{"id": id}, err
	case "delete_job":
		var args struct {
			ID jobID `json:"id"`
		}
		if err := decodeJSON(c.Arguments, &args); err != nil {
			return nil, err
		}
		return map[string]bool{"ok": true}, m.deleteJob(args.ID)
	}
	panic("command definition has no implementation")
}
