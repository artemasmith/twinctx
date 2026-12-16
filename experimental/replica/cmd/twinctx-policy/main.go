// Command twinctx-policy evaluates one JSON batch of record metadata.
package main

import (
	"encoding/json"
	"io"
	"os"
	"slices"

	"github.com/artemasmith/twinctx/experimental/replica/policy"
)

type request struct {
	Records []policy.Record `json:"records"`
	AsOf    string          `json:"as_of"`
}
type response struct {
	Active []string `json:"active"`
	Status string   `json:"status"`
}

func evaluate(in io.Reader, out io.Writer) bool {
	var req request
	decoder := json.NewDecoder(in)
	decoder.DisallowUnknownFields()
	if decoder.Decode(&req) != nil || decoder.Decode(new(any)) != io.EOF || req.Records == nil {
		return false
	}
	at, err := policy.Parse(req.AsOf)
	if err != nil {
		return false
	}
	unique := make(map[string]policy.Record, len(req.Records))
	for _, r := range req.Records {
		if prev, ok := unique[r.Hash]; r.Hash == "" || r.ID == "" || (ok && prev != r) {
			return false
		}
		unique[r.Hash] = r
	}
	result := response{Active: []string{}, Status: "not_found"}
	for hash, w := range policy.Compile(req.Records) {
		switch w.Status {
		case "degraded":
			result.Status = "degraded"
		case "ambiguous":
			if result.Status != "degraded" {
				result.Status = "ambiguous"
			}
		case "verified":
			if w.Start <= at && at < w.End {
				result.Active = append(result.Active, unique[hash].ID)
				if result.Status == "not_found" {
					result.Status = "verified"
				}
			}
		}
	}
	slices.Sort(result.Active)
	return json.NewEncoder(out).Encode(result) == nil
}

func main() {
	if !evaluate(os.Stdin, os.Stdout) {
		os.Exit(2)
	}
}
