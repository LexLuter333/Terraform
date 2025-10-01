package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
)


type CombinedCLI struct {
	Metadata json.RawMessage `json:"metadata"`
	Metrics  Metrics         `json:"metrics"`
	Jobs     []AggregatedJob `json:"jobs"`
	Records  []LogRecord     `json:"records"`
}

func main() {
	args := os.Args[1:]
	if len(args) != 1 {
		fmt.Println("использование: go run . <path/to/tflog.json>")
		return
	}

	path := args[0]
	f, err := os.Open(path)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer f.Close()
	data, err := io.ReadAll(f)
	if err != nil {
		fmt.Println(err)
		return
	}

	m, err := computeMetrics(path, bytes.NewReader(data))
	if err != nil {
		fmt.Println(err)
		return
	}

	var recs []LogRecord
	ch, errc := Parse(bytes.NewReader(data))
	for rec := range ch {
		recs = append(recs, rec)
	}
	if e := <-errc; e != nil {
		fmt.Println(e)
		return
	}

	gm := buildGlobalMetadata(m)
	injectGlobalMetadata(recs, gm)

	jobs := buildJobsFromRecords(m, recs)

	out := CombinedCLI{Metadata: gm, Metrics: m, Jobs: jobs, Records: recs}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "\t")
	_ = enc.Encode(out)
}
