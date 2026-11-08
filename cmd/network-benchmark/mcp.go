package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

// serveMCP exposes the running manager over MCP stdio. stdout is protocol-only.
func serveMCP(ctx context.Context, input io.Reader, output io.Writer, endpoint string) error {
	scanner := bufio.NewScanner(input)
	scanner.Buffer(make([]byte, 4096), maxRequestBytes)
	encoder := json.NewEncoder(output)
	client := &http.Client{Timeout: 30 * time.Second}
	initialized, ready := false, false
	for scanner.Scan() {
		var request rpcRequest
		parseErr := json.Unmarshal(scanner.Bytes(), &request)
		response := map[string]any{"jsonrpc": "2.0", "id": request.ID}
		fail := func(code int, message string) { response["error"] = map[string]any{"code": code, "message": message} }
		if parseErr != nil {
			response["id"] = nil
			fail(-32700, "Parse error")
		} else if request.JSONRPC != "2.0" || request.Method == "" {
			response["id"] = nil
			fail(-32600, "Invalid Request")
		} else {
			if len(request.ID) == 0 {
				if request.Method == "notifications/initialized" && initialized {
					ready = true
				}
				continue
			}
			switch request.Method {
			case "initialize":
				var params struct {
					ProtocolVersion string         `json:"protocolVersion"`
					Capabilities    map[string]any `json:"capabilities"`
					ClientInfo      map[string]any `json:"clientInfo"`
				}
				if initialized {
					fail(-32600, "Already initialized")
				} else if err := json.Unmarshal(request.Params, &params); err != nil || params.ProtocolVersion == "" || params.Capabilities == nil || params.ClientInfo == nil {
					fail(-32602, "Invalid initialization parameters")
				} else {
					initialized = true
					response["result"] = map[string]any{"protocolVersion": mcpVersion, "capabilities": map[string]any{"tools": map[string]bool{}}, "serverInfo": map[string]string{"name": "ddm-network-benchmark", "version": "1.0.0"}}
				}
			case "ping":
				response["result"] = map[string]any{}
			case "tools/list":
				if !ready {
					fail(-32000, "Initialize first")
				} else {
					response["result"] = map[string]any{"tools": toolDefinitions()}
				}
			case "tools/call":
				if !ready {
					fail(-32000, "Initialize first")
					break
				}
				var c command
				if err := json.Unmarshal(request.Params, &c); err != nil || c.Name == "" {
					fail(-32602, "Invalid tool call")
					break
				}
				known := false
				for _, tool := range toolDefinitions() {
					if tool.Name == c.Name {
						known = true
						break
					}
				}
				if !known {
					fail(-32602, "Unknown tool")
					break
				}
				data, err := json.Marshal(c)
				if err != nil {
					return err
				}
				req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(endpoint, "/")+"/api/command", bytes.NewReader(data))
				if err != nil {
					return err
				}
				req.Header.Set("Content-Type", "application/json")
				resp, err := client.Do(req)
				var body []byte
				failed := err != nil
				if err == nil {
					body, err = io.ReadAll(io.LimitReader(resp.Body, maxMCPResponseBytes))
					resp.Body.Close()
					failed = resp.StatusCode != http.StatusOK || err != nil
				}
				if err != nil {
					body = []byte(err.Error())
				}
				response["result"] = map[string]any{"content": []map[string]string{{"type": "text", "text": string(body)}}, "isError": failed}
			default:
				fail(-32601, "Method not found")
			}
		}
		if err := encoder.Encode(response); err != nil {
			return fmt.Errorf("write MCP response: %w", err)
		}
	}
	return scanner.Err()
}
