package github

import "sort"

// numSet is a set of issue numbers kept as sorted, disjoint, non-adjacent
// ranges. Issue numbers are dense, so a repository's set stays a handful of
// ranges however many issues it has, and the cursor stays small.
type numSet [][2]int

func (s *numSet) add(n int) {
	r := *s
	// The first range that ends at or after n-1.
	i := sort.Search(len(r), func(i int) bool { return r[i][1] >= n-1 })
	if i < len(r) && r[i][0] <= n+1 {
		switch {
		case n < r[i][0]:
			r[i][0] = n // the range before ends below n-1, so no merge
		case n > r[i][1]:
			r[i][1] = n
			if i+1 < len(r) && r[i+1][0] <= n+1 {
				r[i][1] = r[i+1][1]
				r = append(r[:i+1], r[i+2:]...)
			}
		}
		*s = r
		return
	}
	r = append(r, [2]int{})
	copy(r[i+1:], r[i:])
	r[i] = [2]int{n, n}
	*s = r
}

func (s numSet) has(n int) bool {
	i := sort.Search(len(s), func(i int) bool { return s[i][1] >= n })
	return i < len(s) && s[i][0] <= n
}

func (s numSet) each(fn func(int)) {
	for _, r := range s {
		for n := r[0]; n <= r[1]; n++ {
			fn(n)
		}
	}
}

func (s numSet) len() int {
	n := 0
	for _, r := range s {
		n += r[1] - r[0] + 1
	}
	return n
}
