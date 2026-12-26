package pabal

import (
	"strings"
	"testing"
)

func TestValidateIDAndTitle(t *testing.T) {
	if !ValidID("room_123-abc.0") {
		t.Fatal("expected valid id")
	}
	if !ValidID(strings.Repeat("a", 128)) {
		t.Fatal("expected 128-byte id to be valid")
	}
	for _, bad := range []string{"", "../bad", "a/b", " room", "bad space", ".leadingdot", "_leading", "-leading", strings.Repeat("a", 129)} {
		if ValidID(bad) {
			t.Fatalf("expected %q to be invalid", bad)
		}
	}
	if got, err := ValidateTitle("  Project Sync  "); err != nil || got != "Project Sync" {
		t.Fatalf("ValidateTitle got=%q err=%v", got, err)
	}
	for _, bad := range []string{"   ", strings.Repeat("a", 201), string([]byte{0xff, 0xfe})} {
		if _, err := ValidateTitle(bad); err == nil {
			t.Fatalf("expected invalid title error for len=%d", len(bad))
		}
	}
}

func TestValidateBodyAndAttachment(t *testing.T) {
	if got, err := ValidateBody("  hello world  "); err != nil || got != "hello world" {
		t.Fatalf("ValidateBody got=%q err=%v", got, err)
	}
	for _, bad := range []string{" ", strings.Repeat("x", MaxBodyBytes+1), string([]byte{0xff, 0xfe})} {
		if _, err := ValidateBody(bad); err == nil {
			t.Fatalf("expected invalid body error for len=%d", len(bad))
		}
	}
	if got, err := ValidateAttachment("image/PNG; charset=binary", 1024); err != nil || got != "image/png" {
		t.Fatalf("ValidateAttachment got=%q err=%v", got, err)
	}
	if _, err := ValidateAttachment("text/html", 1024); err == nil {
		t.Fatal("expected text/html to be rejected")
	}
	if _, err := ValidateAttachment("image/png", 0); err == nil {
		t.Fatal("expected zero-size attachment to be rejected")
	}
	if _, err := ValidateAttachment("image/png", -1); err == nil {
		t.Fatal("expected negative-size attachment to be rejected")
	}
	if _, err := ValidateAttachment("image/png", MaxAttachmentBytes+1); err == nil {
		t.Fatal("expected oversized attachment to be rejected")
	}
}

func TestNewCSPRNGTokenAndHash(t *testing.T) {
	tok, hash, err := NewCSPRNGToken()
	if err != nil {
		t.Fatalf("NewCSPRNGToken: %v", err)
	}
	if len(tok) != InviteTokenBytes*2 || len(hash) != 64 || HashToken(tok) != hash {
		t.Fatalf("invalid token/hash lengths: %d %d", len(tok), len(hash))
	}
}

func TestRoomScopeHelpers(t *testing.T) {
	if s, err := NormalizeRoomScope(""); err != nil || s != RoomScopeExternal {
		t.Fatalf("empty scope got=%q err=%v", s, err)
	}
	if !RoomScopeInternalOpen.IsInternal() || !RoomScopeInternalPrivate.IsInternal() || RoomScopeExternal.IsInternal() {
		t.Fatal("unexpected IsInternal results")
	}
	if !RoomScopeExternal.AllowsExternalInvites() || RoomScopeInternalOpen.AllowsExternalInvites() {
		t.Fatal("unexpected AllowsExternalInvites results")
	}
	if _, err := NormalizeRoomScope("unknown"); err == nil {
		t.Fatal("expected invalid scope error")
	}
}

func TestShouldNotifyEvent(t *testing.T) {
	ev := ChatEvent{ParticipantID: "p1", Kind: KindPost, PayloadJSON: `{"body":"hey @alice please review"}`}
	if ShouldNotifyEvent(NotifyAll, ev, "p1", "sender") {
		t.Fatal("self events must not notify")
	}
	if !ShouldNotifyEvent(NotifyAll, ev, "p2", "alice") {
		t.Fatal("NotifyAll should notify")
	}
	if !ShouldNotifyEvent(NotifyMentionsAndShared, ev, "p2", "Alice") {
		t.Fatal("direct mention should notify")
	}
	if ShouldNotifyEvent(NotifyMentionsAndShared, ev, "p3", "bob") {
		t.Fatal("non-mentioned user should not notify under mentions_and_shared")
	}
	if ShouldNotifyEvent(NotifyDigestOnly, ev, "p2", "alice") {
		t.Fatal("digest_only must not trigger live alerts")
	}
	if !ShouldNotifyEvent("", ev, "p2", "alice") {
		t.Fatal("empty policy should default to NotifyAll")
	}
	if ShouldNotifyEvent(NotificationPolicy("unknown"), ev, "p2", "alice") {
		t.Fatal("unknown policy should not notify")
	}
	evAll := ChatEvent{ParticipantID: "p1", Kind: KindPost, PayloadJSON: `{"body":"ping @everyone"}`}
	if !ShouldNotifyEvent(NotifyMentionsAndShared, evAll, "p3", "bob") {
		t.Fatal("@everyone mention should notify")
	}
	evBadJSON := ChatEvent{ParticipantID: "p1", Kind: KindPost, PayloadJSON: `{bad`}
	if ShouldNotifyEvent(NotifyMentionsAndShared, evBadJSON, "p2", "alice") {
		t.Fatal("malformed payload JSON should not notify under mentions_and_shared")
	}
	evReact := ChatEvent{ParticipantID: "p1", Kind: KindReact, PayloadJSON: `{"emoji":"👍","added":true}`}
	if ShouldNotifyEvent(NotifyAll, evReact, "p2", "alice") {
		t.Fatal("reaction events should not notify")
	}
}
