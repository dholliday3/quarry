package model

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"
)

func TestVersion(t *testing.T) {
	sum := sha256.Sum256([]byte("h1\x1fgroup:x:1\x1fpublic\x1fuser:a@x.com"))
	want := hex.EncodeToString(sum[:])[:32]
	if got := Version("h1", []string{"user:a@x.com", "public", "group:x:1"}); got != want {
		t.Errorf("Version = %s, want %s", got, want)
	}
	acl := []string{"b", "a"}
	if Version("h1", acl) != Version("h1", []string{"a", "b"}) {
		t.Error("the ACL's order changed the version")
	}
	if acl[0] != "b" {
		t.Error("Version sorted the caller's slice")
	}
	if Version("h1", acl) == Version("h2", acl) {
		t.Error("a new content hash kept the version")
	}
	if Version("h1", []string{"a"}) == Version("h1", []string{"a", "b"}) {
		t.Error("a new ACL kept the version")
	}
	// The separator keeps a token from running into the hash.
	if Version("h", []string{"1a"}) == Version("h1", []string{"a"}) {
		t.Error("hash and ACL ran together")
	}
	if n := len(Version("", nil)); n != 32 {
		t.Errorf("length %d", n)
	}
}
