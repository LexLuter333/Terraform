package main

import (
	"encoding/json"
	"strings"
	"time"
)

type Meta struct {
	ParsedTime    string      `json:"parsed_time,omitempty"`
	TimeInferred  bool        `json:"time_inferred"`
	LevelInferred bool        `json:"level_inferred"`
	Section       SectionKind `json:"section,omitempty"`
	HasReqBody    bool        `json:"has_http_req_body"`
	HasResBody    bool        `json:"has_http_res_body"`
	ReqID         string      `json:"tf_req_id,omitempty"`
}

func BuildMeta(rec LogRecord) Meta {
	var m Meta
	if t, err := rec.ParsedTime(); err == nil {
		m.ParsedTime = t.Format(time.RFC3339Nano)
	}
	m.TimeInferred = rec.Timestamp == "" && rec.AltTimestamp != ""
	m.LevelInferred = rec.Level != "" && rec.Extras != nil && !hasJSONKey(rec.Extras, "@level")
	m.Section = InferSectionKindFromRecord(rec)
	if req, res, ok := rec.ExtractHTTPBodies(); ok {
		m.HasReqBody = len(req.Raw) > 0
		m.HasResBody = len(res.Raw) > 0
	}
	m.ReqID = readStringFromExtras(rec.Extras, "tf_req_id")
	return m
}

func InjectMeta(rec *LogRecord) {
	if rec == nil {
		return
	}
	meta := BuildMeta(*rec)
	b, err := json.Marshal(meta)
	if err != nil {
		return
	}
	if rec.Extras == nil {
		rec.Extras = make(map[string]json.RawMessage)
	}
	rec.Extras["_meta"] = json.RawMessage(b)
}

func hasJSONKey(m map[string]json.RawMessage, key string) bool {
	if m == nil {
		return false
	}
	_, ok := m[key]
	return ok
}

func readStringFromExtras(m map[string]json.RawMessage, key string) string {
	if m == nil {
		return ""
	}
	b, ok := m[key]
	if !ok || len(b) == 0 {
		return ""
	}
	var s string
	if err := json.Unmarshal(b, &s); err == nil {
		return strings.TrimSpace(s)
	}
	return strings.Trim(string(b), "\"")
}
