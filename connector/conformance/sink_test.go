package conformance

import (
	"testing"

	"github.com/dholliday3/quarry/connector"
)

func doc(id, text string, tokens ...string) connector.Event {
	return connector.Upsert{Doc: connector.Document{ExternalID: id, Title: id, Text: text, ACL: tokens}}
}

func TestSinkAppliesLikeTheEngine(t *testing.T) {
	s := NewSink()
	st, err := s.Apply("src", []connector.Event{
		doc("C1/100", "a", "public"), doc("C1/200", "b", "public"), doc("C1/300", "c", "public"), doc("C2/100", "d", "public"),
		connector.Group{Group: "group:x:team", Members: []string{" Ana@Acme.com ", ""}},
	})
	if err != nil || st.Upserted != 4 || st.Groups != 1 {
		t.Fatalf("%+v %v", st, err)
	}
	if !s.Principal("ana@acme.com").CanSee([]string{"group:x:team"}) {
		t.Error("group members are normalized")
	}
	// Same text, same ACL: unchanged; new ACL alone: an update.
	st, _ = s.Apply("src", []connector.Event{doc("C1/100", "a", "public"), doc("C1/200", "b", "user:ana@acme.com")})
	if st.Unchanged != 1 || st.Upserted != 1 {
		t.Errorf("%+v", st)
	}
	// RetainRange keeps listed ids in [from, to) and leaves the rest alone.
	st, _ = s.Apply("src", []connector.Event{connector.RetainRange{From: "C1/150", To: "C1/~", Keep: []string{"C1/300"}}})
	if st.Deleted != 1 || s.Doc("src", "C1/200") != nil || s.Doc("src", "C1/100") == nil || s.Doc("src", "C2/100") == nil {
		t.Errorf("retain range: %+v %v", st, s.Docs)
	}
	// No upper bound, then Retain over the whole source; other sources stay.
	s.Apply("other", []connector.Event{doc("x", "x", "public")})
	st, _ = s.Apply("src", []connector.Event{connector.RetainRange{From: "C2/", Keep: nil}})
	if st.Deleted != 1 || s.Doc("src", "C2/100") != nil {
		t.Errorf("open range: %+v", st)
	}
	st, _ = s.Apply("src", []connector.Event{connector.Retain{Keep: []string{"C1/300"}}, connector.Delete{ExternalID: "nope"}})
	if st.Deleted != 1 || s.Count() != 2 || s.Doc("other", "x") == nil {
		t.Errorf("retain: %+v %v", st, s.Docs)
	}
	// An empty group membership drops the group.
	s.Apply("src", []connector.Event{connector.Group{Group: "group:x:team"}})
	if s.Principal("ana@acme.com").CanSee([]string{"group:x:team"}) {
		t.Error("an emptied group keeps members")
	}
	if _, err := s.Apply("src", []connector.Event{connector.Group{Group: "eng"}}); err == nil {
		t.Error("a group event must name a group token")
	}
	if _, err := s.Apply("src", []connector.Event{doc(" ", "x", "public")}); err == nil {
		t.Error("an upsert needs an id")
	}
}

func TestCheckACL(t *testing.T) {
	for _, ok := range [][]string{{"public"}, {"user:a@b.com", "domain:b.com", "group:slack:C1"}} {
		if err := CheckACL(ok); err != nil {
			t.Errorf("%v: %v", ok, err)
		}
	}
	for _, bad := range [][]string{nil, {"user:A@b.com"}, {"public", "public"}, {"everyone"}, {"group:x"}, {"domain:"}, {" public"}} {
		if err := CheckACL(bad); err == nil {
			t.Errorf("%v should be refused", bad)
		}
	}
}
