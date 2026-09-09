package service

import (
	"testing"

	"github.com/tidwall/gjson"
)

func TestClaudeSignatureRejected(t *testing.T) {
	cases := []struct {
		name string
		raw  string
		want bool
	}{
		{
			name: "upstream anthropic wording",
			raw:  `{"error":{"message":"messages.1.content.0: Invalid ` + "`signature`" + ` in ` + "`thinking`" + ` block","type":"invalid_request_error"}}`,
			want: true,
		},
		{
			name: "unstyled wording",
			raw:  `{"error":{"message":"messages.3.content.0: Invalid signature in thinking block"}}`,
			want: true,
		},
		{
			name: "mismatch wording",
			raw:  `{"error":{"message":"thinking block signature does not match"}}`,
			want: true,
		},
		{
			name: "different 400 must not trigger a retry",
			raw:  `{"error":{"message":"prompt is too long: 2917140 tokens > 1000000 maximum"}}`,
			want: false,
		},
		{
			name: "budget error must not trigger a retry",
			raw:  "{\"error\":{\"message\":\"`max_tokens` must be greater than `thinking.budget_tokens`\"}}",
			want: false,
		},
		{
			name: "signature word alone is not enough",
			raw:  `{"error":{"message":"Invalid signature in request authentication"}}`,
			want: false,
		},
		{
			name: "empty body",
			raw:  ``,
			want: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := claudeSignatureRejected([]byte(tc.raw)); got != tc.want {
				t.Fatalf("claudeSignatureRejected = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestDemoteGeminiThoughtPartsToText(t *testing.T) {
	t.Run("thought parts become plain text", func(t *testing.T) {
		body := []byte(`{"contents":[
			{"role":"user","parts":[{"text":"hi"}]},
			{"role":"model","parts":[
				{"text":"reasoning here","thought":true,"thoughtSignature":"BAD_SIG"},
				{"text":"visible answer"}
			]}
		]}`)
		out, n := demoteGeminiThoughtPartsToText(body)
		if n != 1 {
			t.Fatalf("demoted = %d, want 1", n)
		}
		parts := gjson.GetBytes(out, "contents.1.parts")
		if parts.Get("0.thought").Exists() || parts.Get("0.thoughtSignature").Exists() {
			t.Fatalf("thought markers survived: %s", out)
		}
		if got := parts.Get("0.text").String(); got != "reasoning here" {
			t.Fatalf("reasoning text lost: %q", got)
		}
		if got := parts.Get("1.text").String(); got != "visible answer" {
			t.Fatalf("sibling text mangled: %q", got)
		}
	})

	t.Run("signed function calls keep their shape, lose only the signature", func(t *testing.T) {
		body := []byte(`{"contents":[{"role":"model","parts":[
			{"functionCall":{"name":"edit","args":{"path":"a"}},"thoughtSignature":"BAD_SIG"}
		]}]}`)
		out, n := demoteGeminiThoughtPartsToText(body)
		if n != 1 {
			t.Fatalf("demoted = %d, want 1", n)
		}
		if gjson.GetBytes(out, "contents.0.parts.0.thoughtSignature").Exists() {
			t.Fatalf("signature survived: %s", out)
		}
		if got := gjson.GetBytes(out, "contents.0.parts.0.functionCall.name").String(); got != "edit" {
			t.Fatalf("function call damaged: %s", out)
		}
	})

	t.Run("empty thought parts are dropped, not emitted as empty text", func(t *testing.T) {
		body := []byte(`{"contents":[{"role":"model","parts":[
			{"text":"   ","thought":true,"thoughtSignature":"BAD"},
			{"text":"kept"}
		]}]}`)
		out, n := demoteGeminiThoughtPartsToText(body)
		if n != 1 {
			t.Fatalf("demoted = %d, want 1", n)
		}
		if got := gjson.GetBytes(out, "contents.0.parts.#").Int(); got != 1 {
			t.Fatalf("parts = %d, want 1: %s", got, out)
		}
		if got := gjson.GetBytes(out, "contents.0.parts.0.text").String(); got != "kept" {
			t.Fatalf("wrong part kept: %s", out)
		}
	})

	t.Run("no thought parts is a no-op", func(t *testing.T) {
		body := []byte(`{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`)
		out, n := demoteGeminiThoughtPartsToText(body)
		if n != 0 || string(out) != string(body) {
			t.Fatalf("body mutated: %s (n=%d)", out, n)
		}
	})

	t.Run("handles the v1internal envelope and invalid input", func(t *testing.T) {
		body := []byte(`{"request":{"contents":[{"role":"model","parts":[{"text":"r","thought":true,"thoughtSignature":"X"}]}]}}`)
		out, n := demoteGeminiThoughtPartsToText(body)
		if n != 1 {
			t.Fatalf("demoted = %d, want 1", n)
		}
		if gjson.GetBytes(out, "request.contents.0.parts.0.thought").Exists() {
			t.Fatalf("thought survived: %s", out)
		}
		for _, bad := range [][]byte{nil, {}, []byte("nope")} {
			if o, k := demoteGeminiThoughtPartsToText(bad); k != 0 || string(o) != string(bad) {
				t.Fatalf("invalid input mutated: %q", o)
			}
		}
	})
}
