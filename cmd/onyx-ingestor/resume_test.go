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

// interruptedRun runs an incremental sync that dies after its first batch and
// returns a function that resumes it.
func interruptedRun(t *testing.T, ingestStatus int) (path string, resume func()) {
	t.Helper()
	broken := true
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/rest/api/search":
			_, _ = io.WriteString(w, `{"totalSize":2}`)
		case r.Method == http.MethodPost:
			body, _ := io.ReadAll(r.Body)
			if strings.Contains(string(body), "confluence-1") {
				w.WriteHeader(ingestStatus)
			}
		case r.URL.Query().Get("cursor") == "":
			_, _ = io.WriteString(w, `{"results":[{"id":"1"}],"_links":{"next":"/rest/api/content/search?cursor=b"}}`)
		case broken:
			w.WriteHeader(http.StatusBadRequest)
		default:
			_, _ = io.WriteString(w, `{"results":[{"id":"2"}]}`)
		}
	}))
	t.Cleanup(srv.Close)
	for k, v := range map[string]string{
		config.EnvConfluenceBaseURL: srv.URL, config.EnvConfluenceToken: "t",
		config.EnvConfluenceAuthType: "bearer", config.EnvConfluenceCQL: "type=page",
		config.EnvConfluenceAttachments: "off", config.EnvOnyxBaseURL: srv.URL,
		config.EnvOnyxAPIKey: "k", config.EnvOnyxCCPairID: "1",
	} {
		t.Setenv(k, v)
	}
	path = filepath.Join(t.TempDir(), "state.json")
	args := []string{"--incremental", "--state-file", path}
	require.Error(t, runSync(context.Background(), "confluence", args))
	return path, func() {
		broken = false
		require.NoError(t, runSync(context.Background(), "confluence", args))
	}
}

func TestResumedRunCheckpointsOriginalStart(t *testing.T) {
	path, resume := interruptedRun(t, http.StatusOK)
	interrupted := time.Now().UTC()
	resume()

	st, err := ingest.LoadState(path)
	require.NoError(t, err)
	assert.Nil(t, st.Resume)
	assert.False(t, st.LastSync.IsZero())
	assert.True(t, st.LastSync.Before(interrupted), "LastSync must predate the interruption")
}

func TestResumedRunHoldsCheckpointAfterEarlierFailure(t *testing.T) {
	path, resume := interruptedRun(t, http.StatusBadRequest)
	resume()

	st, err := ingest.LoadState(path)
	require.NoError(t, err)
	assert.Nil(t, st.Resume, "next run must rescan from the start")
	assert.True(t, st.LastSync.IsZero(), "checkpoint must not pass the failed document")
}
