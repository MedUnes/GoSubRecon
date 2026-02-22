package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	_ "github.com/mattn/go-sqlite3"
)

const MaxConcurrency = 10
const DefaultTimeoutMs = 5000

type Job struct {
	Url       string
	TimeoutMs int64
}
type Result struct {
	Url      string
	Content  string
	Code     int
	Duration time.Duration
}
type Failure struct {
	Url      string
	Message  string
	Code     int
	Duration time.Duration
}
type Channels struct {
	jobs     chan Job
	results  chan Result
	failures chan Failure
}

func NewChannels(size int, capacity int) Channels {
	return Channels{
		make(chan Job, size),
		make(chan Result, capacity),
		make(chan Failure, capacity),
	}
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	reportFilePtr := flag.String("r", "report.txt", "file where to place the report of the scrap")
	flag.Parse()
	if flag.NArg() < 2 {
		logger.Error("Missing sites file argument")
		logger.Info(fmt.Sprintf("Usage: %s <site_list_file> -o [output-dir] -f [reports-file]", os.Args[0]))
		os.Exit(1)
	}
	fileName := flag.Arg(0)
	sites, err := loadSites(fileName)
	if err != nil {
		logger.Error("Error while loading sites (%v)\n", err.Error())
		os.Exit(1)
	}
	db, err := initDb()
	if err != nil {
		logger.Error("Could not open or init DB", "error", err)
		os.Exit(1)

	}
	defer db.Close()

	channels := NewChannels(len(sites), MaxConcurrency)
	bg := context.Background()
	ctx, cancel := context.WithCancel(bg)

	for _, site := range sites {
		channels.jobs <- Job{site, DefaultTimeoutMs}
		logger.Info("Dispatched Scrapping", "site", site)
	}
	close(channels.jobs)
	var wgScrap sync.WaitGroup
	for i := range MaxConcurrency {
		wgScrap.Go(func() { process(i, channels, logger, ctx) })
	}
	var wgPersistence sync.WaitGroup

	wgPersistence.Go(func() { saveResults(channels.results, db, logger, ctx) })
	wgPersistence.Go(func() { saveFailures(channels.failures, reportFilePtr, logger, cancel) })

	wgScrap.Wait()
	close(channels.results)
	close(channels.failures)
	wgPersistence.Wait()

	logger.Info("Closed channels results & failures")
	logger.Info("Done Scrapping")

}
func process(id int, channels Channels, logger *slog.Logger, ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case j, ok := <-channels.jobs:
			if !ok {
				return
			}
			start := time.Now()
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, j.Url, nil)
			duration := time.Since(start)
			if err != nil {
				channels.failures <- Failure{j.Url, err.Error(), 0, duration}
				logger.Warn("Error Scrapping", "site", j.Url)
				continue
			}
			client := &http.Client{
				Timeout: time.Duration(j.TimeoutMs) * time.Millisecond,
			}
			resp, err := client.Do(req)
			if err != nil {
				channels.failures <- Failure{j.Url, err.Error(), 0, duration}
				logger.Warn("Error Scrapping", "site", j.Url)
				continue
			}
			body, err := io.ReadAll(resp.Body)
			if err != nil {
				select {
				case <-ctx.Done():
					return
				case channels.failures <- Failure{j.Url, err.Error(), resp.StatusCode, duration}:
					logger.Warn("Error Scrapping", "site", j.Url)
				}

				resp.Body.Close()
				continue
			}
			select {
			case <-ctx.Done():
				logger.Info("Scrapping aborted!", "error", ctx.Err())
				return
			case channels.results <- Result{j.Url, string(body), resp.StatusCode, duration}:
				logger.Info("Done Scrapping", "site", j.Url)
				resp.Body.Close()
			}

		}
	}
}
func saveResults(results chan Result, db *sql.DB, logger *slog.Logger, ctx context.Context) {
	for r := range results {
		domainName := strings.Replace(r.Url, "https://", "", 1)
		query := `
			INSERT INTO domain (name, updated_at) 
			VALUES (?, ?) 
			ON CONFLICT(name) DO UPDATE SET updated_at = excluded.updated_at 
			RETURNING id;`
		var domainId int64
		err := db.QueryRowContext(ctx, query, domainName, time.Now()).Scan(&domainId)
		if err != nil {
			logger.Warn("Error while fetching domain ID", "domainName", domainName, "error", err.Error())
			continue
		}
		subdomains := parseSubdomains(domainName, r.Content)
		tx, err := db.Begin()
		if err != nil {
			logger.Warn("Error while initializing transaction", "domainName", domainName, "error", err.Error())
			continue
		}
		for _, subdomain := range subdomains {
			_, err := tx.Exec("INSERT OR REPLACE INTO `subdomain` (name, updated_at,domain_id) VALUES (?, ?,?)", subdomain, time.Now(), domainId)
			if err != nil {
				logger.Warn("Error while persisting domain", "domainName", domainName, "error", err.Error())
				continue
			}
		}
		err = tx.Commit()
		if err != nil {
			logger.Warn("Error while committing transaction", "domainName", domainName, "error", err.Error())
			continue
		}
		logger.Info("Persisted all subdomains", "domainName", domainName, "subdomains", len(subdomains))
	}
}
func saveFailures(failures chan Failure, reportFileNamePtr *string, logger *slog.Logger, cancel context.CancelFunc) {
	if reportFileNamePtr == nil || *reportFileNamePtr == "" {
		for range failures {
		}
		return
	}
	reportFileName := *reportFileNamePtr
	reportFile, err := os.Create(reportFileName)
	if err != nil {
		logger.Warn("Error while creating failure report file", "file", reportFileName)
		cancel()
		return
	}
	for failure := range failures {
		var line []byte
		line, err = json.Marshal(failure)
		if err != nil {
			logger.Warn("Error while marshalling to failure report file", "file", reportFileName, "url", failure.Url)
			continue
		}
		line = append(line, '\n')
		_, err = reportFile.Write(line)
		if err != nil {
			logger.Warn("Error while writing to failure report file", "file", reportFileName)
			continue
		}
	}
	reportFile.Close()
	logger.Info("Failure report content written successfully", "file", reportFileName)
}
func loadSites(fileName string) ([]string, error) {
	content, err := os.ReadFile(fileName)
	if err != nil {
		return nil, err
	}
	if !isTextContent(content) {
		return nil, fmt.Errorf("file %s contains non textual data", fileName)
	}
	sites := strings.Split(string(content), "\n")
	for i, site := range sites {
		if !strings.HasPrefix(site, "http") {
			sites[i] = "https://" + site
		}
	}
	return sites, nil
}
func initDb() (*sql.DB, error) {
	db, err := sql.Open("sqlite3", "./domains.sqlite")
	if err != nil {
		return nil, err
	}
	sqlStatement := `
	CREATE TABLE IF NOT EXISTS domain (
	    id INTEGER PRIMARY KEY AUTOINCREMENT,
	    created_at datetime,
	    updated_at datetime,
	    name TEXT,
	    CONSTRAINT name_unique UNIQUE(name)
	);
	CREATE TABLE IF NOT EXISTS subdomain (
	    id INTEGER PRIMARY KEY AUTOINCREMENT,
		created_at datetime,
	    updated_at datetime,
	    name TEXT,
	    domain_id  INT,
	    FOREIGN KEY (domain_id) REFERENCES domain(id),
	   CONSTRAINT name_unique UNIQUE(name)

	)
`
	_, err = db.Exec(sqlStatement)
	if err != nil {
		return nil, err
	}
	return db, nil

}
func isTextContent(content []byte) bool {
	return utf8.Valid(content) && !bytes.Contains(content, []byte{0})
}

func parseSubdomains(domainName string, htmlContent string) []string {

	r := regexp.MustCompile("[a-zA-Z0-9\\.]+\\." + regexp.QuoteMeta(domainName))
	sites := r.FindAllString(htmlContent, -1)
	slices.Sort(sites)
	return slices.Compact(sites)
}
