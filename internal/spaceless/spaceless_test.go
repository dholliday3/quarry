package spaceless

import (
	"strings"
	"testing"
)

func TestIndexAndQuery(t *testing.T) {
	for _, c := range []struct{ text, index, terms, rest string }{
		{"Refund policy, naïve résumé", "", "", "Refund policy, naïve résumé"},
		{"返金ポリシー", "返 返金 金 金ポ ポリ リシ シー", "返金 金ポ ポリ リシ シー", ""},
		{"iPhoneの設定 guide", "iphone の設 設 設定 定", "iphone の設 設定", "guide"},
		{"税", "税", "税", ""},
		{"ジョン・スミス。", "ジョ ョン スミ ミス", "ジョ ョン スミ ミス", ""},
		{"환불 정책", "환불 정책", "환불 정책", ""},
		{"นโยบาย", "นโ โย ยบ บา าย", "นโ โย ยบ บา าย", ""},
	} {
		if got := Index(c.text); got != c.index {
			t.Errorf("Index(%q) = %q, want %q", c.text, got, c.index)
		}
		terms, rest := Query(c.text)
		if strings.Join(terms, " ") != c.terms || rest != c.rest {
			t.Errorf("Query(%q) = %q, %q, want %q, %q", c.text, terms, rest, c.terms, c.rest)
		}
	}
}
