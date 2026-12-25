package pabal

import "testing"

func TestValidateIDAndTitle(t *testing.T) {
	if !ValidID("room_123-abc.0") {
		t.Fatal("expected valid id")
	}
	for _, bad := range []string{"", "../bad", "a/b", " room", "bad space"} {
		if ValidID(bad) {
			t.Fatalf("expected %q to be invalid", bad)
		}
	}
	if _, err := ValidateTitle("  Project Sync  "); err != nil {
		t.Fatalf("unexpected title error: %v", err)
	}
	if _, err := ValidateTitle("   "); err == nil {
		t.Fatal("expected empty title error")
	}
}

func TestValidateBodyAndAttachment(t *testing.T) {
	if _, err := ValidateBody("hello world"); err != nil {
		t.Fatalf("unexpected body error: %v", err)
	}
	if _, err := ValidateBody(" "); err == nil {
		t.Fatal("expected empty body error")
	}
	if got, err := ValidateAttachment("image/PNG; charset=binary", 1024); err != nil || got != "image/png" {
		t.Fatalf("ValidateAttachment got=%q err=%v", got, err)
	}
	if _, err := ValidateAttachment("text/html", 1024); err == nil {
		t.Fatal("expected text/html to be rejected")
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
}
