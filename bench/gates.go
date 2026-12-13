package bench

import (
	"encoding/json"
	"fmt"
	"os"
	"path"
	"strings"
)

// Gate is one threshold a run must meet. The metric is a name from
// Results.Metrics, such as "keyword.ndcg@10" or "hybrid.p95_ms".
//
// With Ref empty the test is `metric Op Value`; with Ref set it is
// `metric Op (Ref + Value)`, for relative gates such as "hybrid beats
// keyword by 0.02".
type Gate struct {
	Name   string  `json:"name"`
	Metric string  `json:"metric"`
	Op     string  `json:"op"` // ">=" or "<="
	Value  float64 `json:"value"`
	Ref    string  `json:"ref,omitempty"`
	When   When    `json:"when,omitempty"`
	Note   string  `json:"note,omitempty"`
}

// When limits a gate to the runs it is meant for. Empty fields match all.
type When struct {
	// Dataset is a glob on the dataset name, such as "scifact" or
	// "synthetic-*".
	Dataset string `json:"dataset,omitempty"`
	// MinPassages is the smallest corpus (in passages) the gate applies to.
	MinPassages int `json:"min_passages,omitempty"`
	// Embedder is "hash" or "model".
	Embedder string `json:"embedder,omitempty"`
	// Backend is "postgres" or "typesense".
	Backend string `json:"backend,omitempty"`
}

// GateFile is the gates file.
type GateFile struct {
	Gates []Gate `json:"gates"`
}

// GateResult is a gate's outcome.
type GateResult struct {
	Gate
	// Status is pass, fail or skip.
	Status    string  `json:"status"`
	Actual    float64 `json:"actual,omitempty"`
	Threshold float64 `json:"threshold,omitempty"`
	Reason    string  `json:"reason,omitempty"`
}

// LoadGates reads a gates file.
func LoadGates(file string) ([]Gate, error) {
	data, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	var gf GateFile
	dec := json.NewDecoder(strings.NewReader(string(data)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&gf); err != nil {
		return nil, fmt.Errorf("%s: %w", file, err)
	}
	for i, g := range gf.Gates {
		if g.Metric == "" || (g.Op != ">=" && g.Op != "<=") {
			return nil, fmt.Errorf("%s: gate %d (%q) needs a metric and an op of >= or <=", file, i, g.Name)
		}
		if _, err := path.Match(g.When.Dataset, ""); err != nil {
			return nil, fmt.Errorf("%s: gate %q: dataset pattern: %w", file, g.Name, err)
		}
	}
	return gf.Gates, nil
}

// RunInfo is what gate conditions are matched against.
type RunInfo struct {
	Dataset  string
	Passages int
	Embedder string
	Backend  string
}

func (w When) matches(r RunInfo) (bool, string) {
	if w.Dataset != "" {
		if ok, _ := path.Match(w.Dataset, r.Dataset); !ok {
			return false, "dataset is " + r.Dataset
		}
	}
	if w.MinPassages > 0 && r.Passages < w.MinPassages {
		return false, fmt.Sprintf("corpus has %d passages, gate needs %d", r.Passages, w.MinPassages)
	}
	if w.Embedder != "" && w.Embedder != r.Embedder {
		return false, "embedder is " + r.Embedder + ", gate needs " + w.Embedder
	}
	if w.Backend != "" && w.Backend != r.Backend {
		return false, "backend is " + r.Backend
	}
	return true, ""
}

// Evaluate checks gates against a run's metrics.
func Evaluate(gates []Gate, info RunInfo, metrics map[string]float64) []GateResult {
	out := make([]GateResult, 0, len(gates))
	for _, g := range gates {
		res := GateResult{Gate: g}
		if ok, why := g.When.matches(info); !ok {
			res.Status, res.Reason = "skip", why
			out = append(out, res)
			continue
		}
		actual, ok := metrics[g.Metric]
		if !ok {
			res.Status, res.Reason = "skip", g.Metric+" was not measured"
			out = append(out, res)
			continue
		}
		threshold := g.Value
		if g.Ref != "" {
			ref, ok := metrics[g.Ref]
			if !ok {
				res.Status, res.Reason = "skip", g.Ref+" was not measured"
				out = append(out, res)
				continue
			}
			threshold = ref + g.Value
		}
		res.Actual, res.Threshold = actual, round(threshold)
		pass := actual >= threshold
		if g.Op == "<=" {
			pass = actual <= threshold
		}
		res.Status = "fail"
		if pass {
			res.Status = "pass"
		}
		out = append(out, res)
	}
	return out
}

// Failed counts failed gates.
func Failed(rs []GateResult) int {
	n := 0
	for _, r := range rs {
		if r.Status == "fail" {
			n++
		}
	}
	return n
}
