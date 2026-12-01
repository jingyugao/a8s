package storage

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/jingyugao/a8s/platform"
	"github.com/jingyugao/a8s/platform/thread"
)

func TestThreadDeltaFields(t *testing.T) {
	event, err := projectedThreadEvent(thread.Event{Kind: "message.delta",
		Payload: json.RawMessage(`{"messageId":"answer","text":"one\u0000two"}`)})
	if err != nil {
		t.Fatal(err)
	}
	fields, err := readThreadEventFields(event)
	if err != nil || fields.MessageID != "answer" || fields.Text != "one\ufffdtwo" {
		t.Fatalf("delta fields %#v, %v", fields, err)
	}
	for _, payload := range []string{`{"text":"missing ID"}`, `{"messageId":"spaces between"}`, `{"messageId":"answer","text":5}`} {
		if _, err := readThreadEventFields(thread.Event{Kind: "message.delta", Payload: json.RawMessage(payload)}); !errors.Is(err, platform.ErrInvalid) {
			t.Fatalf("expected invalid delta fields, got %v", err)
		}
	}
}

func TestThreadEventProjectionIdentity(t *testing.T) {
	final, err := readThreadEventFields(thread.Event{Kind: "message.completed",
		Payload: json.RawMessage(`{"id":"public-answer","messageId":"alternate-answer","text":"final"}`)})
	if err != nil || final.MessageID != "public-answer" {
		t.Fatalf("final fields %#v, %v", final, err)
	}
	tool, err := readThreadEventFields(thread.Event{Kind: "tool.completed", Payload: json.RawMessage(`{"toolCallId":"tool-1"}`)})
	if err != nil || tool.CallID != "tool-1" {
		t.Fatalf("tool fields %#v, %v", tool, err)
	}
}
