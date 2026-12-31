// Command onyx-ingestor syncs external content into Onyx via its ingestion
// API. Add new sources by implementing ingest.Source under internal/
// and registering a branch below.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/joho/godotenv"

	"onyx-ingestor/internal/config"
	"onyx-ingestor/internal/confluence"
	"onyx-ingestor/internal/ingest"
	"onyx-ingestor/internal/onyx"
)

// version may be set at build time with -ldflags "-X main.version=vX.Y.Z".
var version = "dev"

// transport carries all HTTP traffic; nil means the default. Tests replace it.
var transport http.RoundTripper

func main() {
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, nil)))
	// Load .env when present; real environment variables take precedence
	// (godotenv.Load never overrides variables that are already set).
	if err := godotenv.Load(); err == nil {
		slog.Debug("loaded configuration from .env")
	}
	if err := run(context.Background(), os.Args[1:]); err != nil {
		slog.Error("command failed", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		usage()
		return errors.New("no command provided")
	}
	switch args[0] {
	case "sync":
		if len(args) < 2 {
			usage()
			return errors.New("sync requires a source, e.g. `sync confluence`")
		}
		return runSync(ctx, args[1], args[2:])
	case "version":
		fmt.Printf("onyx-ingestor %s\n", version)
		return nil
	default:
		usage()
		return fmt.Errorf("unknown command %q", args[0])
	}
}

// mapFromStrings converts a config allow-list into the set the source
// expects; nil input returns nil, meaning "package defaults".
func mapFromStrings(in []string) map[string]bool {
	if in == nil {
		return nil
	}
	out := make(map[string]bool, len(in))
	for _, t := range in {
		out[t] = true
	}
	return out
}

func usage() {
	fmt.Fprint(os.Stderr, `onyx-ingestor syncs external content into Onyx.

Usage:
  onyx-ingestor sync confluence [--cql CQL] [--page-size N] [--max-pages N] [--dry-run]
                                [--max-failures N] [--incremental] [--state-file PATH]
                                [--sync-lookback D]
  onyx-ingestor version

Configuration comes from environment variables; see README.md.
`)
}

// runSync resolves the named source and runs the ingestion pipeline. To add
// a source (e.g. Google Drive), implement ingest.Source in
// internal/<name> and add a case here.
func runSync(ctx context.Context, sourceName string, args []string) error {
	cfg, err := config.Load(os.Getenv)
	if err != nil {
		return err
	}
	sourceHTTP := &http.Client{Timeout: cfg.HTTPTimeout, Transport: transport}
	sink := onyx.NewClient(cfg.OnyxBaseURL, cfg.OnyxAPIKey, cfg.OnyxCCPairID, cfg.OnyxIngestionPath,
		&http.Client{Timeout: cfg.OnyxHTTPTimeout, Transport: transport})

	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	var source ingest.Source
	var opts ingest.Options
	var st ingest.State
	var truncated bool
	var incremental bool
	var stateFile string
	// marker is what a resume cursor saved by this sync carries; a resumed
	// run inherits it from the interrupted one.
	started := time.Now().UTC()
	marker := ingest.ResumeState{Started: started}
	var failedBefore bool // inherited from the interrupted run

	switch sourceName {
	case "confluence":
		fs := flag.NewFlagSet("sync confluence", flag.ContinueOnError)
		cql := fs.String("cql", "", "CQL query selecting pages to sync (overrides CONFLUENCE_CQL)")
		pageSize := fs.Int("page-size", 50, "pages per Confluence API request (max 100)")
		maxPages := fs.Int("max-pages", 0, "stop after N API requests (0 = no limit)")
		dryRun := fs.Bool("dry-run", false, "fetch and map pages without calling Onyx")
		maxFailures := fs.Int("max-failures", 10, "failed documents tolerated before the run aborts (0 = abort on first failure)")
		inc := fs.Bool("incremental", false, "only sync pages modified since the last successful run")
		sf := fs.String("state-file", ".onyx-ingestor-state.json", "checkpoint file for --incremental")
		lookback := fs.Duration("sync-lookback", 2*time.Minute, "overlap subtracted from the last sync time to absorb indexing lag")
		if err := fs.Parse(args); err != nil {
			return err
		}
		incremental = *inc
		stateFile = *sf
		if *cql != "" {
			cfg.ConfluenceCQL = *cql
		}
		if cfg.ConfluenceCQL == "" {
			return fmt.Errorf("CQL is required: set CONFLUENCE_CQL or pass --cql")
		}

		mode, err := confluence.ResolveMode(cfg.ConfluenceAuthType, cfg.ConfluenceUsername, cfg.ConfluenceCloudID)
		if err != nil {
			return err
		}
		client, err := confluence.NewClient(confluence.Options{
			BaseURL: cfg.ConfluenceBaseURL,
			Auth: confluence.Auth{
				Mode:     mode,
				Username: cfg.ConfluenceUsername,
				Token:    cfg.ConfluenceToken,
				CloudID:  cfg.ConfluenceCloudID,
			},
		}, sourceHTTP)
		if err != nil {
			return err
		}
		slog.Info("confluence auth", "mode", mode.String())
		if total, cerr := client.CountPages(ctx, cfg.ConfluenceCQL); cerr != nil {
			slog.Warn("could not count confluence pages; progress will run without a total", "error", cerr)
		} else {
			slog.Info("confluence pages matching CQL", "cql", cfg.ConfluenceCQL, "total", total)
		}
		since := time.Time{}
		st, err = ingest.LoadState(stateFile)
		if err != nil {
			return err
		}
		if incremental {
			if st.Source == sourceName && !st.LastSync.IsZero() {
				since = st.LastSync.Add(-*lookback)
				slog.Info("incremental sync", "since", since.Format(time.RFC3339), "state_file", stateFile)
			} else {
				slog.Info("incremental sync: no prior checkpoint, running a full sync to bootstrap", "state_file", stateFile)
			}
		}
		var src *confluence.Source
		if since.IsZero() {
			src = confluence.NewSource(client, cfg.ConfluenceCQL, *pageSize, *maxPages)
		} else {
			src = confluence.NewIncrementalSource(client, cfg.ConfluenceCQL, since, *pageSize, *maxPages)
		}
		source = src
		src.SetAttachments(confluence.AttachmentOptions{
			Enabled:  cfg.ConfluenceAttachments,
			Types:    mapFromStrings(cfg.ConfluenceAttachmentTypes),
			MaxBytes: int64(cfg.ConfluenceAttachmentMaxBytes),
			MaxChars: cfg.ConfluenceAttachmentMaxChars,

			MaxFailures: *maxFailures,
			MaxRequests: *maxPages,
		})
		if cfg.ConfluenceAttachments {
			slog.Info("confluence attachments enabled",
				"types", cfg.ConfluenceAttachmentTypes,
				"max_bytes", cfg.ConfluenceAttachmentMaxBytes,
				"max_chars", cfg.ConfluenceAttachmentMaxChars)
		}
		// A --max-pages run is intentionally truncated: the resume marker
		// must survive completion cleanup, and no checkpoint advances.
		truncated = *maxPages > 0
		opts.DryRun = *dryRun
		opts.MaxFailures = *maxFailures
		if !opts.DryRun {
			resumable, ok := source.(ingest.ResumableSource)
			if ok {
				if st.Resume != nil && st.Source == sourceName && st.Resume.ValidFor(cfg.ConfluenceCQL, since) {
					resumable.ResumeFrom(st.Resume.NextURL)
					marker = *st.Resume
					failedBefore = marker.Failed
					// A full rescan inherits nothing from the interrupted run.
					resumable.SetRejectHook(func() {
						marker.Started, marker.Failed, failedBefore = started, false, false
					})
					slog.Info("resuming from saved cursor", "state_file", stateFile)
				}
				marker.CQL, marker.Since = cfg.ConfluenceCQL, since
				resumable.SetCursorHook(resumeCheckpoint(&st, stateFile, sourceName, &marker))
			}
		}
		if total, cerr := client.CountPages(ctx, cfg.ConfluenceCQL); cerr != nil {
			slog.Warn("could not count confluence pages; progress will run without a total", "error", cerr)
		} else {
			slog.Info("confluence pages matching CQL", "cql", cfg.ConfluenceCQL, "total", total)
		}
	default:
		usage()
		return fmt.Errorf("unsupported source %q: only confluence is implemented", sourceName)
	}

	stats, err := ingest.Run(ctx, source, failureMarker{sink, &marker}, opts)
	if af, ok := source.(interface{ AttachmentFailures() int }); ok {
		stats.Failed += af.AttachmentFailures()
	}
	slog.Info("sync finished",
		"source", sourceName,
		"seen", stats.Seen,
		"ingested", stats.Ingested,
		"skipped", stats.Skipped,
		"failed", stats.Failed,
		"dry_run", opts.DryRun,
	)
	// Tolerated failures still fail the command so its caller can retry. A
	// --max-pages run ignores inherited ones: a retry would not re-send them.
	var failedErr error
	if stats.Failed > 0 || (marker.Failed && !truncated) {
		failedErr = fmt.Errorf("sync incomplete: %d documents failed (failed before resume: %t)", stats.Failed, failedBefore)
	}
	// Advance the checkpoint only after a fully clean run. A failure or a
	// tolerated-but-failed document leaves the old timestamp, so the next
	// run re-scans the whole window (cheap: unchanged pages are skipped by
	// Onyx via doc_updated_at).
	if err == nil && incremental && !opts.DryRun && !truncated {
		if stats.Failed > 0 || marker.Failed {
			slog.Warn("documents failed; checkpoint not advanced, resume cursor cleared",
				"failed", stats.Failed, "failed_before_resume", failedBefore, "state_file", stateFile)
			if st.Resume != nil {
				st.Resume = nil
				if serr := ingest.SaveState(stateFile, st); serr != nil {
					return fmt.Errorf("save sync checkpoint: %w", serr)
				}
			}
			return failedErr
		}
		if serr := ingest.SaveState(stateFile, ingest.State{Source: sourceName, LastSync: marker.Started}); serr != nil {
			return fmt.Errorf("save sync checkpoint: %w", serr)
		}
	}
	// A completed full sync clears any resume marker while preserving the
	// incremental timestamp; a crashed run leaves the marker in place so
	// the next run resumes mid-stream.
	if err == nil && !incremental && !opts.DryRun && !truncated && st.Resume != nil {
		st.Resume = nil
		if serr := ingest.SaveState(stateFile, st); serr != nil {
			return fmt.Errorf("save sync checkpoint: %w", serr)
		}
	}
	if err != nil {
		return err
	}
	return failedErr
}

// failureMarker records on marker that a document failed to ingest.
type failureMarker struct {
	sink   ingest.Sink
	marker *ingest.ResumeState
}

func (f failureMarker) Ingest(ctx context.Context, doc onyx.Document) error {
	err := f.sink.Ingest(ctx, doc)
	if err != nil && ctx.Err() == nil {
		f.marker.Failed = true
	}
	return err
}

// resumeCheckpoint returns a cursor hook that records the resume cursor in
// st and the state file, along with marker. An empty cursor clears it.
func resumeCheckpoint(st *ingest.State, stateFile, sourceName string, marker *ingest.ResumeState) func(string) {
	return func(next string) {
		st.Source = sourceName
		if next == "" {
			// Drop the marker now so a later attachment failure cannot make
			// the next full sync resume mid-stream and skip earlier pages.
			if st.Resume == nil {
				return
			}
			st.Resume = nil
		} else {
			resume := *marker
			resume.NextURL = next
			st.Resume = &resume
		}
		if err := ingest.SaveState(stateFile, *st); err != nil {
			slog.Warn("could not save resume checkpoint", "state_file", stateFile, "error", err)
		}
	}
}
