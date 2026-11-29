package upstream_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/blobarchive/bloar/index/upstream"
)

// TestMalformedFlagTakesPrecedenceOverOptimistic pins the order in which a read
// judges its safety flags. A flag that is present but not a boolean makes the
// whole answer malformed, so every read reports it -- naming the flag -- even
// when execution_optimistic:true would otherwise produce the typed
// ExecutionOptimisticError, which callers treat as a liveness condition rather
// than a malformed response. A missing flag keeps its existing place in each
// read's order, so an optimistic answer that merely omits a later flag is still
// the typed transient.
func TestMalformedFlagTakesPrecedenceOverOptimistic(t *testing.T) {
	root := "0x" + strings.Repeat("11", 32)
	parent := "0x" + strings.Repeat("22", 32)
	commit := "0x" + strings.Repeat("ab", 48)
	header := func(finalized, canonical string) string {
		return `{"execution_optimistic":true,` + finalized +
			`"data":{"root":"` + root + `",` + canonical +
			`"header":{"message":{"slot":"100","parent_root":"` + parent + `"}}}}`
	}
	blinded := func(finalized string) string {
		return `{"execution_optimistic":true,` + finalized +
			`"data":{"message":{"body":{"blob_kzg_commitments":["` + commit + `"]}}}}`
	}
	var rootBytes [32]byte
	rootBytes[31] = 1

	head := func(b *upstream.BlockClient) error { _, _, err := b.Head(context.Background()); return err }
	headerAt := func(b *upstream.BlockClient) error { _, _, _, err := b.Header(context.Background(), 100); return err }
	finalizedHeader := func(b *upstream.BlockClient) error {
		_, _, err := b.FinalizedHeader(context.Background())
		return err
	}
	commitments := func(b *upstream.BlockClient) error { _, err := b.Commitments(context.Background(), 7); return err }
	commitmentsByRoot := func(b *upstream.BlockClient) error {
		_, err := b.CommitmentsByRoot(context.Background(), rootBytes)
		return err
	}

	cases := []struct {
		name string
		read func(*upstream.BlockClient) error
		body string
		// field is the flag the malformed-answer error must name; empty means the
		// read must instead return the typed optimistic transient.
		field string
	}{
		{"head with malformed finalized", head, header(`"finalized":"bad",`, `"canonical":true,`), "finalized"},
		{"head with malformed canonical", head, header(`"finalized":false,`, `"canonical":"bad",`), "data.canonical"},
		{"header with malformed finalized", headerAt, header(`"finalized":"bad",`, `"canonical":true,`), "finalized"},
		{"header with malformed canonical", headerAt, header(`"finalized":true,`, `"canonical":"bad",`), "data.canonical"},
		{"finalized header with malformed finalized", finalizedHeader, header(`"finalized":"bad",`, `"canonical":true,`), "finalized"},
		{"finalized commitments with malformed finalized", commitments, blinded(`"finalized":"bad",`), "finalized"},
		{"provisional commitments with malformed finalized", commitmentsByRoot, blinded(`"finalized":"bad",`), "finalized"},

		{"head missing finalized stays optimistic", head, header(``, `"canonical":true,`), ""},
		{"header missing finalized stays optimistic", headerAt, header(``, `"canonical":true,`), ""},
		{"finalized commitments missing finalized stay optimistic", commitments, blinded(``), ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()
			b, err := upstream.NewBlockClient(upstream.Config{BaseURL: srv.URL, MaxAttempts: 1, Backoff: time.Millisecond})
			if err != nil {
				t.Fatalf("NewBlockClient: %v", err)
			}
			err = tc.read(b)
			if err == nil {
				t.Fatal("read accepted the response")
			}
			var optimistic *upstream.ExecutionOptimisticError
			isOptimistic := errors.As(err, &optimistic)
			if tc.field == "" {
				if !isOptimistic {
					t.Fatalf("error %T %v; want ExecutionOptimisticError", err, err)
				}
				return
			}
			if isOptimistic {
				t.Fatalf("malformed %s was reported as ExecutionOptimisticError: %v", tc.field, err)
			}
			if want := `field ` + tc.field + ` is "bad"`; !strings.Contains(err.Error(), want) {
				t.Fatalf("error %q does not name the malformed flag: want it to contain %q", err.Error(), want)
			}
		})
	}
}
