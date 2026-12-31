package main

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"onyx-ingestor/internal/config"
	"onyx-ingestor/internal/ingest"
)

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

var seeded = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// interruptedRun runs an incremental sync from an existing checkpoint that dies
// after its first batch, and returns a function that resumes it. An expired
// cursor is rejected on resume, forcing a rescan.
func interruptedRun(t *testing.T, ingestStatus int, expired bool) (path string, resume func() error) {
	t.Helper()
	resumed, firstPages := false, 0
	handler := func(w http.ResponseWriter, r *http.Request) {
		cursor := r.URL.Query().Get("cursor")
		switch {
		case r.URL.Path == "/rest/api/search":
			_, _ = io.WriteString(w, `{"totalSize":2}`)
		case r.Method == http.MethodPost:
			body, _ := io.ReadAll(r.Body)
			if !resumed && strings.Contains(string(body), "confluence-1") {
				w.WriteHeader(ingestStatus)
			}
		case cursor == "":
			firstPages++
			next := "b"
			if resumed {
				next = "c"
			}
			_, _ = io.WriteString(w, `{"results":[{"id":"1"}],"_links":{"next":"/rest/api/content/search?cursor=`+next+`"}}`)
		case cursor == "b" && (!resumed || expired):
			w.WriteHeader(http.StatusBadRequest)
		default:
			_, _ = io.WriteString(w, `{"results":[{"id":"2"}]}`)
		}
	}
	transport = transportFunc(func(r *http.Request) (*http.Response, error) {
		rec := httptest.NewRecorder()
		handler(rec, r)
		return rec.Result(), nil
	})
	t.Cleanup(func() { transport = nil })
	for k, v := range map[string]string{
		config.EnvConfluenceBaseURL: "https://confluence.example.com", config.EnvConfluenceToken: "t",
		config.EnvConfluenceAuthType: "bearer", config.EnvConfluenceCQL: "type=page",
		config.EnvConfluenceAttachments: "off", config.EnvOnyxBaseURL: "https://onyx.example.com",
		config.EnvOnyxAPIKey: "k", config.EnvOnyxCCPairID: "1",
	} {
		t.Setenv(k, v)
	}
	path = filepath.Join(t.TempDir(), "state.json")
	require.NoError(t, ingest.SaveState(path, ingest.State{Source: "confluence", LastSync: seeded}))
	args := []string{"--incremental", "--state-file", path}
	require.Error(t, runSync(context.Background(), "confluence", args))
	return path, func() error {
		resumed = true
		err := runSync(context.Background(), "confluence", args)
		want := 1 // only the interrupted run reads the first batch
		if expired {
			want = 2
		}
		assert.Equal(t, want, firstPages)
		return err
	}
}

func TestResumedRunCheckpointsOriginalStart(t *testing.T) {
	path, resume := interruptedRun(t, http.StatusOK, false)
	interrupted := time.Now().UTC()
	require.NoError(t, resume())

	st, err := ingest.LoadState(path)
	require.NoError(t, err)
	assert.Nil(t, st.Resume)
	assert.True(t, st.LastSync.After(seeded), "checkpoint must advance")
	assert.True(t, st.LastSync.Before(interrupted), "LastSync must predate the interruption")
}

func TestResumedRunHoldsCheckpointAfterEarlierFailure(t *testing.T) {
	path, resume := interruptedRun(t, http.StatusBadRequest, false)
	require.ErrorContains(t, resume(), "failed before resume: true")

	st, err := ingest.LoadState(path)
	require.NoError(t, err)
	assert.Nil(t, st.Resume, "next run must rescan from the start")
	assert.True(t, st.LastSync.Equal(seeded), "checkpoint must not pass the failed document")
}

func TestRejectedCursorRescanForgetsEarlierRun(t *testing.T) {
	path, resume := interruptedRun(t, http.StatusBadRequest, true)
	interrupted := time.Now().UTC()
	require.NoError(t, resume())

	st, err := ingest.LoadState(path)
	require.NoError(t, err)
	assert.True(t, st.LastSync.After(interrupted), "a full rescan checkpoints its own start")
}

func TestToleratedFailureFailsCommand(t *testing.T) {
	for _, mode := range []string{"incremental", "full"} {
		t.Run(mode, func(t *testing.T) {
			// Sets the environment; the transport is replaced below.
			path, _ := interruptedRun(t, http.StatusOK, false)
			require.NoError(t, ingest.SaveState(path, ingest.State{Source: "confluence", LastSync: seeded}))
			ingestStatus := http.StatusBadRequest
			transport = transportFunc(func(r *http.Request) (*http.Response, error) {
				rec := httptest.NewRecorder()
				if r.Method == http.MethodPost {
					rec.WriteHeader(ingestStatus)
				} else {
					_, _ = io.WriteString(rec, `{"results":[{"id":"1"}]}`)
				}
				return rec.Result(), nil
			})
			args := []string{"--state-file", path}
			if mode == "incremental" {
				args = append(args, "--incremental")
			}

			require.ErrorContains(t, runSync(context.Background(), "confluence", args), "1 documents failed")
			st, err := ingest.LoadState(path)
			require.NoError(t, err)
			assert.True(t, st.LastSync.Equal(seeded), "checkpoint must not pass the failed document")

			ingestStatus = http.StatusOK
			require.NoError(t, runSync(context.Background(), "confluence", args), "a retry must recover")
		})
	}
}

// serveSync answers page searches with pages(cursor), attachment searches with
// one attachment whose download fails, and ingests with ingest(body).
func serveSync(pages func(cursor string) string, ingest func(body string) int) {
	transport = transportFunc(func(r *http.Request) (*http.Response, error) {
		rec := httptest.NewRecorder()
		q := r.URL.Query()
		switch {
		case r.Method == http.MethodPost:
			body, _ := io.ReadAll(r.Body)
			rec.WriteHeader(ingest(string(body)))
		case strings.Contains(r.URL.Path, "/download/"):
			rec.WriteHeader(http.StatusBadRequest)
		case strings.Contains(q.Get("cql"), "type=attachment"):
			_, _ = io.WriteString(rec, `{"results":[{"id":"a1","title":"a.txt","_links":{"download":"/download/a1"}}]}`)
		default:
			_, _ = io.WriteString(rec, pages(q.Get("cursor")))
		}
		return rec.Result(), nil
	})
}

func TestFailedAttachmentFailsCommand(t *testing.T) {
	path, _ := interruptedRun(t, http.StatusOK, false)
	require.NoError(t, ingest.SaveState(path, ingest.State{Source: "confluence", LastSync: seeded}))
	t.Setenv(config.EnvConfluenceAttachments, "on")
	serveSync(func(string) string { return `{"results":[{"id":"1"}]}` }, func(string) int { return http.StatusOK })

	err := runSync(context.Background(), "confluence", []string{"--state-file", path})
	require.ErrorContains(t, err, "1 documents failed")
}

func TestInheritedFailure(t *testing.T) {
	for name, tc := range map[string]struct {
		resumeArgs []string
		wantErr    string
	}{
		"full run reports it":      {nil, "failed before resume: true"},
		"max-pages run ignores it": {[]string{"--max-pages", "1"}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			path, _ := interruptedRun(t, http.StatusOK, false)
			require.NoError(t, ingest.SaveState(path, ingest.State{Source: "confluence", LastSync: seeded}))
			serveSync(func(cursor string) string {
				if cursor == "" {
					return `{"results":[{"id":"1"}],"_links":{"next":"/rest/api/content/search?cursor=b"}}`
				}
				return `{"results":[{"id":"2"}]}`
			}, func(body string) int {
				if strings.Contains(body, "confluence-1") {
					return http.StatusBadRequest
				}
				return http.StatusOK
			})
			args := []string{"--state-file", path}
			require.ErrorContains(t, runSync(context.Background(), "confluence", append(args, "--max-pages", "1")), "1 documents failed")

			err := runSync(context.Background(), "confluence", append(args, tc.resumeArgs...))
			if tc.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.wantErr)
			}
		})
	}
}
