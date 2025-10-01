package main

import (
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"
)

type Metrics struct {
	TotalRecords  int                 `json:"totalRecords"`
	Levels        map[string]int      `json:"levels"`
	UnknownLevel  int                 `json:"unknownLevel"`
	TimeStart     *time.Time          `json:"timeStart,omitempty"`
	TimeEnd       *time.Time          `json:"timeEnd,omitempty"`
	WithTime      int                 `json:"withTime"`
	InferredTime  int                 `json:"inferredTime"`
	NoTime        int                 `json:"noTime"`
	Modules       map[string]int      `json:"modules"`
	SectionsCount map[SectionKind]int `json:"sectionsCount"`
	HTTPReqBodies int                 `json:"httpReqBodies"`
	HTTPResBodies int                 `json:"httpResBodies"`
	HTTPReqBytes  int                 `json:"httpReqBytes"`
	HTTPResBytes  int                 `json:"httpResBytes"`
	ExtrasKeyFreq map[string]int      `json:"extrasKeyFreq"`
	ErrorSamples  []string            `json:"errorSamples"`
}

type CombinedResponse struct {
	Metadata json.RawMessage `json:"metadata"`
	Metrics  Metrics         `json:"metrics"`
	Records  []LogRecord     `json:"records"`
	Jobs     []AggregatedJob `json:"jobs"`
}

type metadataJob struct {
	ID          string `json:"id,omitempty"`
	Type        string `json:"type,omitempty"`
	Project     string `json:"project,omitempty"`
	Environment string `json:"environment,omitempty"`
	User        string `json:"user,omitempty"`
	StartTime   string `json:"start_time,omitempty"`
}

type metadataMetrics struct {
	TotalProcessed int            `json:"total_processed"`
	Levels         map[string]int `json:"levels"`
	CurrentSection string         `json:"current_section,omitempty"`
}

type metadataProcessing struct {
	Host          string `json:"host,omitempty"`
	PluginVersion string `json:"plugin_version,omitempty"`
	ProcessingID  string `json:"processing_id,omitempty"`
}

type metadataEnvelope struct {
	JobsSummary    []string           `json:"jobs_summary,omitempty"`
	Metrics        metadataMetrics    `json:"metrics"`
	Processing     metadataProcessing `json:"processing,omitempty"`
	RunStart       string             `json:"run_start,omitempty"`
	RunEnd         string             `json:"run_end,omitempty"`
	RunDurationSec int64              `json:"run_duration_sec,omitempty"`
	ErrorsCount    int                `json:"errors_count"`
	WarningsCount  int                `json:"warnings_count"`
	ProjectStatus  string             `json:"project_status,omitempty"`
}

type AggregatedJob struct {
	ID        string         `json:"id"`
	Type      string         `json:"type,omitempty"`
	Project   string         `json:"project,omitempty"`
	Start     string         `json:"start,omitempty"`
	End       string         `json:"end,omitempty"`
	DurationS int64          `json:"duration_sec,omitempty"`
	Count     int            `json:"count"`
	Levels    map[string]int `json:"levels,omitempty"`
}

func extractJobID(r LogRecord) string {
	if r.Extras == nil {
		return ""
	}
	for _, k := range []string{"tf_req_id", "X-Request-Id", "tf_http_trans_id"} {
		if b, ok := r.Extras[k]; ok && len(b) > 0 {
			var s string
			if json.Unmarshal(b, &s) == nil && s != "" {
				return s
			}
		}
	}
	return ""
}

func buildJobsFromRecords(m Metrics, recs []LogRecord) []AggregatedJob {
	type acc struct {
		first, last  time.Time
		count        int
		levels       map[string]int
		typ, project string
	}
	groups := map[string]*acc{}
	for _, r := range recs {
		id := extractJobID(r)
		if id == "" {
			continue
		}
		g := groups[id]
		if g == nil {
			g = &acc{levels: map[string]int{}}
			groups[id] = g
		}
		if t, err := r.ParsedTime(); err == nil {
			if g.first.IsZero() || t.Before(g.first) {
				g.first = t
			}
			if g.last.IsZero() || t.After(g.last) {
				g.last = t
			}
		}
		g.count++
		lvl := strings.ToLower(string(r.Level))
		if lvl == "" {
			lvl = "unknown"
		}
		g.levels[lvl]++
		if g.typ == "" {
			if m.SectionsCount[SectionApply] > 0 {
				g.typ = "terraform_apply"
			} else if m.SectionsCount[SectionPlan] > 0 {
				g.typ = "terraform_plan"
			}
		}
		if g.project == "" && r.Extras != nil {
			if b, ok := r.Extras["tf_provider_addr"]; ok && len(b) > 0 {
				var s string
				if json.Unmarshal(b, &s) == nil && s != "" {
					parts := strings.Split(s, "/")
					g.project = parts[len(parts)-1]
				}
			}
		}
	}
	type kv struct {
		id string
		a  *acc
	}
	var list []kv
	for id, a := range groups {
		list = append(list, kv{id, a})
	}
	sort.Slice(list, func(i, j int) bool { return list[i].a.first.Before(list[j].a.first) })
	out := make([]AggregatedJob, 0, len(list))
	for _, it := range list {
		a := it.a
		var s, e string
		var dur int64
		if !a.first.IsZero() {
			s = a.first.Format(time.RFC3339Nano)
		}
		if !a.last.IsZero() {
			e = a.last.Format(time.RFC3339Nano)
			dur = int64(a.last.Sub(a.first).Seconds())
		}
		out = append(out, AggregatedJob{ID: it.id, Type: a.typ, Project: a.project, Start: s, End: e, DurationS: dur, Count: a.count, Levels: a.levels})
	}
	return out
}

func pickCurrentSection(m Metrics) string {
	if m.SectionsCount[SectionApply] > 0 {
		return string(SectionApply)
	}
	if m.SectionsCount[SectionPlan] > 0 {
		return string(SectionPlan)
	}
	return ""
}

func deriveJobFromLogs(m Metrics, recs []LogRecord) metadataJob {
	var job metadataJob
	if m.SectionsCount[SectionApply] > 0 {
		job.Type = "terraform_apply"
	} else if m.SectionsCount[SectionPlan] > 0 {
		job.Type = "terraform_plan"
	}
	if m.TimeStart != nil {
		job.StartTime = m.TimeStart.Format(time.RFC3339Nano)
	}
	for _, r := range recs {
		if r.Extras == nil {
			continue
		}
		if b, ok := r.Extras["tf_req_id"]; ok && len(b) > 0 {
			var s string
			if json.Unmarshal(b, &s) == nil && s != "" {
				job.ID = s
				break
			}
		}
		if b, ok := r.Extras["X-Request-Id"]; ok && len(b) > 0 {
			var s string
			if json.Unmarshal(b, &s) == nil && s != "" {
				job.ID = s
				break
			}
		}
		if b, ok := r.Extras["tf_http_trans_id"]; ok && len(b) > 0 {
			var s string
			if json.Unmarshal(b, &s) == nil && s != "" {
				job.ID = s
				break
			}
		}
	}
	for _, r := range recs {
		if r.Extras == nil {
			continue
		}
		if b, ok := r.Extras["tf_provider_addr"]; ok && len(b) > 0 {
			var s string
			if json.Unmarshal(b, &s) == nil && s != "" {
				parts := strings.Split(s, "/")
				job.Project = parts[len(parts)-1]
				break
			}
		}
	}
	return job
}

func buildGlobalMetadata(m Metrics) json.RawMessage {
	status := "unknown"
	if m.SectionsCount[SectionApply] > 0 {
		if len(m.ErrorSamples) > 0 || m.Levels["error"] > 0 {
			status = "apply_failed"
		} else {
			status = "apply_completed"
		}
	} else if m.SectionsCount[SectionPlan] > 0 {
		status = "planning"
	}

	var runStartStr, runEndStr string
	var durSec int64
	if m.TimeStart != nil {
		runStartStr = m.TimeStart.Format(time.RFC3339Nano)
	}
	if m.TimeEnd != nil {
		runEndStr = m.TimeEnd.Format(time.RFC3339Nano)
		if m.TimeStart != nil {
			durSec = int64(m.TimeEnd.Sub(*m.TimeStart).Seconds())
		}
	}

	env := metadataEnvelope{
		RunStart:       runStartStr,
		RunEnd:         runEndStr,
		RunDurationSec: durSec,
		ErrorsCount:    m.Levels["error"],
		WarningsCount:  m.Levels["warn"],
		ProjectStatus:  status,
	}
	b, _ := json.Marshal(env)
	return json.RawMessage(b)
}

func injectGlobalMetadata(recs []LogRecord, meta json.RawMessage) {
	for i := range recs {
		if recs[i].Extras == nil {
			recs[i].Extras = make(map[string]json.RawMessage)
		}
		recs[i].Extras["metadata"] = meta
	}
}

func computeMetrics(fileName string, r io.Reader) (Metrics, error) {
	records, errs := Parse(r)
	m := Metrics{
		Levels:        make(map[string]int),
		Modules:       make(map[string]int),
		SectionsCount: make(map[SectionKind]int),
		ExtrasKeyFreq: make(map[string]int),
	}

	var start, end time.Time
	currentKind := SectionUnknown
	var sectionStart time.Time

	for rec := range records {
		m.TotalRecords++
		if t, err := rec.ParsedTime(); err == nil {
			if m.WithTime == 0 {
				start = t
			}
			if end.IsZero() || t.After(end) {
				end = t
			}
			m.WithTime++
			if rec.Timestamp == "" && rec.AltTimestamp != "" {
				m.InferredTime++
			}
		} else {
			m.NoTime++
		}

		lvl := strings.ToLower(string(rec.Level))
		if lvl == "" {
			lvl = "unknown"
			m.UnknownLevel++
		}
		m.Levels[lvl]++

		if rec.Module != "" {
			m.Modules[rec.Module]++
		}

		if k := InferSectionKindFromRecord(rec); k != SectionUnknown {
			if currentKind == SectionUnknown {
				currentKind = k
				if ts, err := rec.ParsedTime(); err == nil {
					sectionStart = ts
				}
			} else if k != currentKind {
				m.SectionsCount[currentKind]++
				if !sectionStart.IsZero() {
					if _, err := rec.ParsedTime(); err == nil {
						// длительности можно добавить позднее при необходимости
					}
				}
				currentKind = k
				if ts, err := rec.ParsedTime(); err == nil {
					sectionStart = ts
				} else {
					sectionStart = time.Time{}
				}
			}
		}

		if req, res, ok := rec.ExtractHTTPBodies(); ok {
			if len(req.Raw) > 0 {
				m.HTTPReqBodies++
				m.HTTPReqBytes += len(req.Raw)
			}
			if len(res.Raw) > 0 {
				m.HTTPResBodies++
				m.HTTPResBytes += len(res.Raw)
			}
		}

		if rec.Extras != nil {
			for k := range rec.Extras {
				m.ExtrasKeyFreq[k]++
			}
		}

		if lvl == "error" {
			if t, err := rec.ParsedTime(); err == nil {
				m.ErrorSamples = append(m.ErrorSamples, fmt.Sprintf("%s [%s] %s", t.Format("2006-01-02 15:04:05.000Z07:00"), rec.Module, rec.Message))
			} else {
				m.ErrorSamples = append(m.ErrorSamples, fmt.Sprintf("[no time] [%s] %s", rec.Module, rec.Message))
			}
		}
	}

	if err := <-errs; err != nil {
		return m, err
	}
	if m.WithTime > 0 {
		m.TimeStart, m.TimeEnd = &start, &end
	}
	return m, nil
}
