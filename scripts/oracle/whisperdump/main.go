// whisperdump reads every Whisper archive under -root and emits the stored
// points as JSON with exact IEEE-754 bit patterns.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/go-graphite/go-whisper"
)

type point struct {
	Timestamp int64  `json:"timestamp"`
	ValueBits string `json:"value_bits"`
	Value     string `json:"value"`
}

type series struct {
	Name     string    `json:"name"`
	Points   []point   `json:"points"`
	Archives []archive `json:"archives"`
}

type archive struct {
	SecondsPerPoint int64   `json:"seconds_per_point"`
	Points          []point `json:"points"`
}

func metricName(root, path string) string {
	rel, err := filepath.Rel(root, path)
	if err != nil {
		rel = path
	}
	rel = strings.TrimSuffix(rel, ".wsp")
	if strings.HasPrefix(rel, "_tagged/") {
		base := filepath.Base(rel)
		if len(base) == 64 && strings.Trim(base, "0123456789abcdef") == "" {
			return "_tagged_hashed_" + base
		}
		return strings.ReplaceAll(base, "_DOT_", ".")
	}
	return strings.ReplaceAll(rel, string(filepath.Separator), ".")
}

func collect(w *whisper.Whisper, name string, now int64) ([]point, []archive, error) {
	seen := map[int64]point{}
	collected := func(ts *whisper.TimeSeries) []point {
		points := []point{}
		if ts == nil {
			return points
		}
		for _, p := range ts.Points() {
			if math.IsNaN(p.Value) {
				continue
			}
			item := point{
				Timestamp: int64(p.Time),
				ValueBits: fmt.Sprintf("%d", math.Float64bits(p.Value)),
				Value:     fmt.Sprintf("%v", p.Value),
			}
			points = append(points, item)
			seen[item.Timestamp] = item
		}
		sort.Slice(points, func(i, j int) bool { return points[i].Timestamp < points[j].Timestamp })
		return points
	}

	whisper.Now = func() time.Time { return time.Unix(now, 0) }
	retentions := w.Retentions()
	archives := make([]archive, 0, len(retentions))
	for _, retention := range retentions {
		maxRetention := int64(retention.MaxRetention())
		ts, err := w.Fetch(int(now-maxRetention), int(now))
		if err != nil {
			return nil, nil, err
		}
		archives = append(archives, archive{
			SecondsPerPoint: int64(retention.SecondsPerPoint()),
			Points:          collected(ts),
		})
	}
	if len(retentions) > 0 {
		window := int64(retentions[0].MaxRetention())
		whisper.Now = func() time.Time { return time.Unix(now+window, 0) }
		ts, err := w.Fetch(int(now+1), int(now+window))
		if err != nil {
			return nil, nil, err
		}
		future := collected(ts)
		if len(future) > 0 {
			archives[0].Points = append(archives[0].Points, future...)
			sort.Slice(archives[0].Points, func(i, j int) bool {
				return archives[0].Points[i].Timestamp < archives[0].Points[j].Timestamp
			})
		}
	}

	points := make([]point, 0, len(seen))
	for _, p := range seen {
		points = append(points, p)
	}
	sort.Slice(points, func(i, j int) bool { return points[i].Timestamp < points[j].Timestamp })
	return points, archives, nil
}

func main() {
	root := flag.String("root", "", "Whisper data directory")
	now := flag.Int64("now", time.Now().Unix(), "reference Unix timestamp")
	summary := flag.Bool("summary", false, "print series and point counts instead of full points")
	prefix := flag.String("prefix", "", "only include metric names with this prefix")
	flag.Parse()
	if *root == "" {
		fmt.Fprintln(os.Stderr, "usage: whisperdump -root DIR [-now UNIX] [-summary] [-prefix PREFIX]")
		os.Exit(2)
	}
	var all []series
	err := filepath.Walk(*root, func(path string, info os.FileInfo, err error) error {
		if err != nil || info == nil || info.IsDir() || !strings.HasSuffix(path, ".wsp") {
			return nil
		}
		name := metricName(*root, path)
		if *prefix != "" && !strings.HasPrefix(name, *prefix) {
			return nil
		}
		w, openErr := whisper.Open(path)
		if openErr != nil {
			return fmt.Errorf("open %s: %w", path, openErr)
		}
		defer w.Close()
		points, archives, fetchErr := collect(w, name, *now)
		if fetchErr != nil {
			return fmt.Errorf("fetch %s: %w", path, fetchErr)
		}
		all = append(all, series{Name: name, Points: points, Archives: archives})
		return nil
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "whisperdump:", err)
		os.Exit(1)
	}
	sort.Slice(all, func(i, j int) bool { return all[i].Name < all[j].Name })
	if *summary {
		total := 0
		nonEmpty := 0
		for _, s := range all {
			total += len(s.Points)
			if len(s.Points) > 0 {
				nonEmpty++
			}
		}
		encoder := json.NewEncoder(os.Stdout)
		if err := encoder.Encode(map[string]int{
			"series":    len(all),
			"non_empty": nonEmpty,
			"points":    total,
		}); err != nil {
			fmt.Fprintln(os.Stderr, "whisperdump:", err)
			os.Exit(1)
		}
		return
	}
	encoder := json.NewEncoder(os.Stdout)
	if err := encoder.Encode(all); err != nil {
		fmt.Fprintln(os.Stderr, "whisperdump:", err)
		os.Exit(1)
	}
}
