package main

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"onyx-ingestor/internal/ingest"
)

func TestResumeCheckpointSavesAndClearsCursor(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	lastSync := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	st := ingest.State{Source: "confluence", LastSync: lastSync}
	hook := resumeCheckpoint(&st, path, "confluence", &ingest.ResumeState{CQL: "type=page"})

	hook("/rest/next")
	saved, err := ingest.LoadState(path)
	require.NoError(t, err)
	require.NotNil(t, saved.Resume)
	assert.Equal(t, "/rest/next", saved.Resume.NextURL)

	hook("")
	saved, err = ingest.LoadState(path)
	require.NoError(t, err)
	assert.Nil(t, saved.Resume)
	assert.True(t, saved.LastSync.Equal(lastSync))
}
