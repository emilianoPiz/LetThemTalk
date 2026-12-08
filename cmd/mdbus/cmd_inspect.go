package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"path/filepath"
	"sort"
	"time"

	"github.com/emilianopizzuti/letThemTalk/internal/message"
	"github.com/emilianopizzuti/letThemTalk/internal/transport"
)

type ThreadSummary struct {
	ThreadID     string                    `json:"thread_id"`
	MessageCount int                       `json:"message_count"`
	LatestStatus message.Status            `json:"latest_status"`
	LastUpdated  time.Time                 `json:"last_updated"`
	Messages     []transport.StoredMessage `json:"messages"`
}

type InspectReport struct {
	BusDir      string                    `json:"bus_dir"`
	GeneratedAt time.Time                 `json:"generated_at"`
	Threads     []ThreadSummary           `json:"threads"`
	Malformed   []transport.StoredMessage `json:"malformed,omitempty"`
}

func (a *App) runInspect(ctx context.Context, args []string) int {
	fs := flag.NewFlagSet("inspect", flag.ContinueOnError)
	var (
		busDir    string
		threadID  string
		agent     string
		statusRaw string
		folders   stringSliceFlag
		jsonOut   bool
	)

	fs.StringVar(&busDir, "bus", ".mdbus", "path to the mdbus root directory")
	fs.StringVar(&threadID, "thread", "", "filter by thread_id")
	fs.StringVar(&agent, "agent", "", "filter by from_agent or to_agent")
	fs.StringVar(&statusRaw, "status", "", "filter by message status")
	fs.Var(&folders, "folder", "folder to inspect (inbox|outbox|processed|dead-letter, repeatable)")
	fs.BoolVar(&jsonOut, "json", false, "output report as JSON")

	if code, ok := a.parseFlags(fs, args); !ok {
		return code
	}

	if busDir == "" {
		fmt.Fprintln(a.stderr, "mdbus inspect: --bus must not be empty")
		return 2
	}

	var status message.Status
	if statusRaw != "" {
		parsed, err := message.ParseStatus(statusRaw)
		if err != nil {
			fmt.Fprintf(a.stderr, "mdbus inspect: invalid --status: %v\n", err)
			return 2
		}
		status = parsed
	}

	parsedFolders, err := parseInspectFolders(folders)
	if err != nil {
		fmt.Fprintf(a.stderr, "mdbus inspect: %v\n", err)
		return 2
	}

	tr, err := a.newTransport(busDir)
	if err != nil {
		fmt.Fprintf(a.stderr, "mdbus inspect: %v\n", err)
		return 1
	}

	stored, err := tr.List(ctx, transport.ListFilter{
		Folders:  parsedFolders,
		ThreadID: threadID,
		Agent:    agent,
		Status:   status,
	})
	if err != nil {
		fmt.Fprintf(a.stderr, "mdbus inspect: %v\n", err)
		return 1
	}

	absBusDir, err := filepath.Abs(busDir)
	if err != nil {
		absBusDir = busDir
	}

	report := buildInspectReport(absBusDir, stored, time.Now().UTC())

	if jsonOut {
		out, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			fmt.Fprintf(a.stderr, "mdbus inspect: marshal report: %v\n", err)
			return 1
		}
		fmt.Fprintln(a.stdout, string(out))
		return 0
	}

	a.printInspectTable(report)
	return 0
}

func parseInspectFolders(raw []string) ([]transport.Folder, error) {
	if len(raw) == 0 {
		return []transport.Folder{
			transport.FolderInbox,
			transport.FolderOutbox,
			transport.FolderProcessed,
			transport.FolderDeadLetter,
		}, nil
	}

	seen := make(map[transport.Folder]struct{}, len(raw))
	out := make([]transport.Folder, 0, len(raw))
	for _, f := range raw {
		folder := transport.Folder(f)
		switch folder {
		case transport.FolderInbox, transport.FolderOutbox, transport.FolderProcessed, transport.FolderDeadLetter:
			if _, ok := seen[folder]; !ok {
				seen[folder] = struct{}{}
				out = append(out, folder)
			}
		default:
			return nil, fmt.Errorf("invalid --folder %q (expected inbox, outbox, processed, or dead-letter)", f)
		}
	}
	return out, nil
}

func buildInspectReport(busDir string, stored []transport.StoredMessage, now time.Time) InspectReport {
	byThread := make(map[string][]transport.StoredMessage)
	var malformed []transport.StoredMessage

	for _, sm := range stored {
		if sm.Message == nil {
			malformed = append(malformed, sm)
			continue
		}
		tid := sm.Message.ThreadID
		byThread[tid] = append(byThread[tid], sm)
	}

	threads := make([]ThreadSummary, 0, len(byThread))
	for tid, msgs := range byThread {
		sort.Slice(msgs, func(i, j int) bool {
			ti := msgs[i].Message.Timestamp
			tj := msgs[j].Message.Timestamp
			if !ti.Equal(tj) {
				return ti.Before(tj)
			}
			if msgs[i].Message.ID != msgs[j].Message.ID {
				return msgs[i].Message.ID < msgs[j].Message.ID
			}
			return msgs[i].Ref.Filename < msgs[j].Ref.Filename
		})

		last := msgs[len(msgs)-1].Message
		threads = append(threads, ThreadSummary{
			ThreadID:     tid,
			MessageCount: len(msgs),
			LatestStatus: last.Status,
			LastUpdated:  last.Timestamp,
			Messages:     msgs,
		})
	}

	sort.Slice(threads, func(i, j int) bool {
		if !threads[i].LastUpdated.Equal(threads[j].LastUpdated) {
			return threads[i].LastUpdated.After(threads[j].LastUpdated)
		}
		return threads[i].ThreadID < threads[j].ThreadID
	})

	return InspectReport{
		BusDir:      busDir,
		GeneratedAt: now,
		Threads:     threads,
		Malformed:   malformed,
	}
}

func (a *App) printInspectTable(report InspectReport) {
	fmt.Fprintf(a.stdout, "Bus: %s (generated %s)\n", report.BusDir, report.GeneratedAt.Format(time.RFC3339))
	if len(report.Threads) == 0 && len(report.Malformed) == 0 {
		fmt.Fprintln(a.stdout, "No messages found.")
		return
	}

	if len(report.Threads) > 0 {
		fmt.Fprintf(a.stdout, "\n%-24s %-6s %-12s %s\n", "THREAD_ID", "COUNT", "STATUS", "LAST_UPDATED")
		for _, t := range report.Threads {
			fmt.Fprintf(a.stdout, "%-24s %-6d %-12s %s\n",
				t.ThreadID, t.MessageCount, t.LatestStatus, t.LastUpdated.UTC().Format(time.RFC3339))
		}
	}

	if len(report.Malformed) > 0 {
		fmt.Fprintf(a.stdout, "\nMalformed / Dead-letter files (%d):\n", len(report.Malformed))
		for _, m := range report.Malformed {
			reason := m.ParseError
			if m.DeadLetter != nil {
				reason = fmt.Sprintf("%s: %s", m.DeadLetter.Code, m.DeadLetter.Reason)
			}
			fmt.Fprintf(a.stdout, "  [%s] %s (%s)\n", m.Ref.Folder, m.Ref.Filename, reason)
		}
	}
}
