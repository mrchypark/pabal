package pabal

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

const defaultHTTPAgentTimeout = 60 * time.Second

// HTTPAgentInvokerConfig configures the standard HTTP AgentInvoker adapter.
type HTTPAgentInvokerConfig struct {
	EndpointURL string
	BearerToken string
	HTTPClient  *http.Client
}

// HTTPAgentInvoker invokes an external assistant/agent runtime over HTTP JSON.
type HTTPAgentInvoker struct {
	endpointURL string
	bearerToken string
	client      *http.Client
}

// NewHTTPAgentInvoker constructs an HTTPAgentInvoker from cfg.
func NewHTTPAgentInvoker(cfg HTTPAgentInvokerConfig) (*HTTPAgentInvoker, error) {
	ep := strings.TrimSpace(cfg.EndpointURL)
	if ep == "" {
		return nil, fmt.Errorf("%w: agent endpoint URL is required", ErrInvalidInput)
	}
	u, err := url.Parse(ep)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
		return nil, fmt.Errorf("%w: invalid agent endpoint URL %q", ErrInvalidInput, ep)
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = newDefaultHTTPClient(defaultHTTPAgentTimeout)
	}
	return &HTTPAgentInvoker{
		endpointURL: ep,
		bearerToken: strings.TrimSpace(cfg.BearerToken),
		client:      hc,
	}, nil
}

// OpenAgentInvokerFromEnv creates an HTTPAgentInvoker when PABAL_AGENT_URL is set,
// returning (nil, nil) when unconfigured.
func OpenAgentInvokerFromEnv() (AgentInvoker, error) {
	ep := strings.TrimSpace(os.Getenv("PABAL_AGENT_URL"))
	if ep == "" {
		return nil, nil
	}
	timeout := defaultHTTPAgentTimeout
	if raw := strings.TrimSpace(os.Getenv("PABAL_AGENT_TIMEOUT")); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d <= 0 {
			return nil, fmt.Errorf("%w: invalid PABAL_AGENT_TIMEOUT %q", ErrInvalidInput, raw)
		}
		timeout = d
	}
	return NewHTTPAgentInvoker(HTTPAgentInvokerConfig{
		EndpointURL: ep,
		BearerToken: os.Getenv("PABAL_AGENT_TOKEN"),
		HTTPClient:  newDefaultHTTPClient(timeout),
	})
}

type httpAgentRequest struct {
	WorkspaceID     string `json:"workspace_id"`
	RoomID          string `json:"room_id"`
	SessionKey      string `json:"session_key"`
	ConnectionID    string `json:"connection_id,omitempty"`
	ActorSubject    string `json:"actor_subject"`
	ActorName       string `json:"actor_display_name,omitempty"`
	Prompt          string `json:"prompt"`
	ParentMessageID string `json:"parent_message_id,omitempty"`
}

type httpAgentResponse struct {
	AgentID   string `json:"agent_id"`
	AgentName string `json:"agent_name"`
	ReplyText string `json:"reply_text"`
	Meta      any    `json:"meta,omitempty"`
}

// Invoke posts req as JSON to the configured HTTP agent endpoint and decodes its reply.
func (a *HTTPAgentInvoker) Invoke(ctx context.Context, req AgentInvokeRequest) (AgentInvokeResult, error) {
	payload, err := marshalJSONFast(httpAgentRequest{
		WorkspaceID:     req.WorkspaceID,
		RoomID:          req.RoomID,
		SessionKey:      req.SessionKey,
		ConnectionID:    req.ConnectionID,
		ActorSubject:    req.Actor.Subject,
		ActorName:       req.Actor.DisplayName,
		Prompt:          req.Prompt,
		ParentMessageID: req.ParentMessageID,
	})
	if err != nil {
		return AgentInvokeResult{}, err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, a.endpointURL, bytes.NewReader(payload))
	if err != nil {
		return AgentInvokeResult{}, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if a.bearerToken != "" {
		httpReq.Header.Set("Authorization", "Bearer "+a.bearerToken)
	}
	resp, err := a.client.Do(httpReq)
	if err != nil {
		return AgentInvokeResult{}, fmt.Errorf("invoke agent: %w", err)
	}
	defer resp.Body.Close()

	const maxAgentRespBytes = 1 << 20
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxAgentRespBytes+1))
	if err != nil {
		return AgentInvokeResult{}, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		snippet := body
		if len(snippet) > 1024 {
			snippet = snippet[:1024]
		}
		return AgentInvokeResult{}, fmt.Errorf("agent endpoint returned status %d: %s", resp.StatusCode, strings.TrimSpace(string(snippet)))
	}
	if len(body) > maxAgentRespBytes {
		return AgentInvokeResult{}, fmt.Errorf("agent response exceeds %d bytes", maxAgentRespBytes)
	}
	var out httpAgentResponse
	if err := unmarshalJSONFast(body, &out); err != nil {
		return AgentInvokeResult{}, fmt.Errorf("decode agent response: %w", err)
	}
	return AgentInvokeResult{
		AgentID:   out.AgentID,
		AgentName: out.AgentName,
		ReplyText: out.ReplyText,
		Meta:      out.Meta,
	}, nil
}
