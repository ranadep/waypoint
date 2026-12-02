package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"waypoint/internal/queue"
	"waypoint/internal/worker"
)

// claude calls the Anthropic Messages API with the standard library, to keep
// the dependency list at pgx. A non-2xx answer (429, 529) is an ordinary error:
// the job retries with backoff and the steps already paid for are replayed.
type claude struct {
	url, key, model string
	http            *http.Client
}

func (c *claude) ask(ctx context.Context, prompt string) (string, error) {
	body, _ := json.Marshal(map[string]any{
		"model": c.model, "max_tokens": 600,
		"messages": []map[string]string{{"role": "user", "content": prompt}},
	})
	req, err := http.NewRequestWithContext(ctx, "POST", c.url, bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("x-api-key", c.key)
	req.Header.Set("anthropic-version", "2023-06-01")
	req.Header.Set("content-type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode/100 != 2 {
		return "", fmt.Errorf("anthropic: %s: %.200s", resp.Status, raw)
	}
	var out struct {
		Content []struct{ Text string } `json:"content"`
	}
	if err := json.Unmarshal(raw, &out); err != nil || len(out.Content) == 0 {
		return "", fmt.Errorf("anthropic: unreadable response: %.200s", raw)
	}
	return out.Content[0].Text, nil
}

// researchAgent is three dependent LLM calls: plan, draft, critique. Each is a
// durable step, so a crash or a 429 on the third never re-bills the first two.
func researchAgent(c *claude) worker.Handler {
	return func(ctx context.Context, q *queue.Queue, j *queue.Job) error {
		var p struct {
			Question string `json:"question"`
		}
		if err := json.Unmarshal(j.Payload, &p); err != nil || strings.TrimSpace(p.Question) == "" {
			return fmt.Errorf("payload needs a question")
		}
		step := func(name, prompt string) (string, error) {
			out, err := q.Step(ctx, j, name, func(ctx context.Context) (any, error) {
				text, err := c.ask(ctx, prompt)
				return map[string]string{"text": text}, err
			})
			var r struct{ Text string }
			if err == nil {
				err = json.Unmarshal(out, &r)
			}
			return r.Text, err
		}
		plan, err := step("plan", "List three short research steps for answering this question:\n"+p.Question)
		if err != nil {
			return err
		}
		draft, err := step("draft", "Question: "+p.Question+"\nPlan:\n"+plan+"\nWrite a concise answer.")
		if err != nil {
			return err
		}
		_, err = step("critique", "Question: "+p.Question+"\nAnswer:\n"+draft+"\nName the weakest claim in this answer.")
		return err
	}
}

func newClaude(key string) *claude {
	return &claude{url: "https://api.anthropic.com/v1/messages", key: key, model: env("ANTHROPIC_MODEL", "claude-haiku-5-5"),
		http: &http.Client{Timeout: 60 * time.Second}}
}
