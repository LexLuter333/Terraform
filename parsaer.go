package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"os"
	"regexp"
	"strings"
	"time"
)

type LogLevel string

type LogRecord struct {
	Level     LogLevel `json:"@level"`           
	Message   string   `json:"@message"`         
	Timestamp string   `json:"@timestamp"`        
	Module    string   `json:"@module,omitempty"` 
	Caller    string   `json:"@caller,omitempty"` 
	AltTimestamp string `json:"timestamp,omitempty"`
	Extras map[string]json.RawMessage `json:"-"`
}

func (r *LogRecord) UnmarshalJSON(b []byte) error {
	type alias LogRecord
	var a alias
	if err := json.Unmarshal(b, &a); err != nil {
		return err
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(b, &raw); err != nil {
		return err
	}
	delete(raw, "@level")
	delete(raw, "@message")
	delete(raw, "@timestamp")
	delete(raw, "@module")
	delete(raw, "@caller")
	delete(raw, "timestamp")

	*r = LogRecord(a)
	r.Extras = raw
	return nil
}

func (r LogRecord) ParsedTime() (time.Time, error) {
	if r.Timestamp != "" {
		if t, err := time.Parse(time.RFC3339Nano, r.Timestamp); err == nil {
			return t, nil
		}
	}

	if r.AltTimestamp != "" {
		layouts := []string{
			time.RFC3339Nano,
			time.RFC3339,
			"2006-01-02T15:04:05.000-0700",
			"2006-01-02T15:04:05-0700",
		}
		for _, l := range layouts {
			if t, err := time.Parse(l, r.AltTimestamp); err == nil {
				return t, nil
			}
		}
	}
	return time.Time{}, errors.New("no parseable timestamp")
}

// Parse читает поток логов в формате JSONL от Terraform и выдаёт элементы LogRecord.
func Parse(r io.Reader) (<-chan LogRecord, <-chan error) {
	out := make(chan LogRecord, 1024)
	errc := make(chan error, 1)

	go func() {
		defer close(out)
		defer close(errc)

		sc := bufio.NewScanner(r)
		const maxLine = 1024 * 1024
		buf := make([]byte, 0, 64*1024)
		sc.Buffer(buf, maxLine)

		for sc.Scan() {
			line := sc.Bytes()
			if len(line) == 0 {
				continue
			}
			var rec LogRecord
			if err := json.Unmarshal(line, &rec); err != nil {
				out <- LogRecord{
					Level:   "error",
					Message: "failed to decode JSON line",
					Extras:  map[string]json.RawMessage{"_raw": json.RawMessage(append([]byte(`"`), append(escape(line), '"')...))},
				}
				continue
			}

			if rec.Level == "" && rec.Message != "" {
				rec.Level = inferLevelFromText(rec.Message)
			}
			if rec.Timestamp == "" && rec.AltTimestamp == "" && rec.Message != "" {
				if t, ok := extractTimestampFromText(rec.Message); ok {
					rec.AltTimestamp = t.Format(time.RFC3339Nano)
				}
			}
			InjectMeta(&rec)
			out <- rec
		}
		if err := sc.Err(); err != nil {
			errc <- err
		}
	}()

	return out, errc
}

func ParseFile(path string) (<-chan LogRecord, <-chan error, func()) {
	f, err := os.Open(path)
	out := make(chan LogRecord)
	errc := make(chan error, 1)
	if err != nil {
		close(out)
		errc <- err
		close(errc)
		return out, errc, func() {}
	}
	records, errs := Parse(f)

	done := make(chan struct{})
	go func() {
		defer close(out)
		for rec := range records {
			select {
			case out <- rec:
			case <-done:
				return
			}
		}
		for e := range errs {
			errc <- e
		}
		close(errc)
	}()
	closeFn := func() { close(done); _ = f.Close() }
	return out, errc, closeFn
}

func escape(b []byte) []byte {
	enc, _ := json.Marshal(string(b))
	if len(enc) >= 2 && enc[0] == '"' && enc[len(enc)-1] == '"' {
		return enc[1 : len(enc)-1]
	}
	return enc
}


func inferLevelFromText(s string) LogLevel {
	ls := strings.ToLower(s)
	if strings.Contains(ls, " error") || strings.HasPrefix(ls, "error") {
		return "error"
	}
	if strings.Contains(ls, " warn") || strings.HasPrefix(ls, "warn") || strings.Contains(ls, "warning") {
		return "warn"
	}
	if strings.Contains(ls, " debug") || strings.HasPrefix(ls, "debug") {
		return "debug"
	}
	if strings.Contains(ls, " trace") || strings.HasPrefix(ls, "trace") {
		return "trace"
	}
	return "info"
}

var (
	reTsRFC3339    = regexp.MustCompile(`\b\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+\-]\d{2}:?\d{2})\b`)
	reTsDateTimeTZ = regexp.MustCompile(`\b\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+\-]\d{2}:?\d{2})?\b`)
	reTsDateOnly   = regexp.MustCompile(`\b\d{4}-\d{2}-\d{2}\b`)
)

func extractTimestampFromText(s string) (time.Time, bool) {
	for _, re := range []*regexp.Regexp{reTsRFC3339, reTsDateTimeTZ, reTsDateOnly} {
		loc := re.FindStringIndex(s)
		if loc == nil {
			continue
		}
		candidate := s[loc[0]:loc[1]]
		layouts := []string{
			time.RFC3339Nano,
			time.RFC3339,
			"2006-01-02 15:04:05.000Z07:00",
			"2006-01-02 15:04:05Z07:00",
			"2006-01-02",
		}
		for _, l := range layouts {
			if t, err := time.Parse(l, candidate); err == nil {
				return t, true
			}
		}
	}
	return time.Time{}, false
}

type SectionKind string

const (
	SectionUnknown SectionKind = "unknown"
	SectionPlan    SectionKind = "plan"
	SectionApply   SectionKind = "apply"
)

func InferSectionKind(msg string) SectionKind {
	ls := strings.ToLower(msg)
	if strings.Contains(ls, "terraform plan") || strings.Contains(ls, "plan:") ||
		strings.HasPrefix(ls, "plan ") || strings.Contains(ls, " plan ") ||
		strings.Contains(ls, "no changes. your infrastructure matches") ||
		strings.Contains(ls, "generating plan") {
		return SectionPlan
	}
	if strings.Contains(ls, "terraform apply") || strings.Contains(ls, "apply complete") ||
		strings.Contains(ls, "apply:") || strings.Contains(ls, "applying") ||
		strings.Contains(ls, "start apply") {
		return SectionApply
	}
	return SectionUnknown
}

func InferSectionKindFromRecord(r LogRecord) SectionKind {
	if k := InferSectionKind(r.Message); k != SectionUnknown {
		return k
	}

	lm := strings.ToLower(r.Module)
	if strings.Contains(lm, "plan") {
		return SectionPlan
	}
	if strings.Contains(lm, "apply") {
		return SectionApply
	}

	if r.Extras != nil {
		for k, v := range r.Extras {
			lk := strings.ToLower(k)
			if strings.Contains(lk, "plan") {
				return SectionPlan
			}
			if strings.Contains(lk, "apply") {
				return SectionApply
			}

			vs := strings.ToLower(string(v))
			if strings.Contains(vs, "plan:") || strings.Contains(vs, "terraform plan") {
				return SectionPlan
			}
			if strings.Contains(vs, "apply complete") || strings.Contains(vs, "terraform apply") {
				return SectionApply
			}
		}
	}
	return SectionUnknown
}

type LazyJSON struct {
	Raw json.RawMessage
}

func (l LazyJSON) Unmarshal(v any) error {
	if len(l.Raw) == 0 || string(l.Raw) == "null" {
		return errors.New("empty json body")
	}
	return json.Unmarshal(l.Raw, v)
}

func (r LogRecord) ExtractHTTPBodies() (req LazyJSON, res LazyJSON, ok bool) {
	if r.Extras == nil {
		return LazyJSON{}, LazyJSON{}, false
	}
	var rq, rs json.RawMessage
	if b, ok := r.Extras["tf_http_req_body"]; ok {
		rq = b
	}
	if b, ok := r.Extras["tf_http_res_body"]; ok {
		rs = b
	}
	if len(rq) == 0 && len(rs) == 0 {
		return LazyJSON{}, LazyJSON{}, false
	}
	return LazyJSON{Raw: rq}, LazyJSON{Raw: rs}, true
}
