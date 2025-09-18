// favicon.go
package favicon

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"axiom2/pkg/config"
	"axiom2/pkg/elasticsearch"

	"go.uber.org/zap"
	"golang.org/x/net/html"
)

// FaviconService handles favicon extraction and hashing
type FaviconService struct {
	esClient   *elasticsearch.Client
	logger     *zap.Logger
	config     config.FaviconConfig
	faviconDir string
	httpClient *http.Client
}

// NewFaviconService creates a new favicon service
func NewFaviconService(esClient *elasticsearch.Client, logger *zap.Logger, faviconDir string) (*FaviconService, error) {
	// Create favicon directory if it doesn't exist
	if err := os.MkdirAll(faviconDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create favicon directory: %w", err)
	}

	// Create HTTP client with better timeout settings and connection pooling
	httpClient := &http.Client{
		Timeout: 10 * time.Second, // Shorter timeout for individual requests
		Transport: &http.Transport{
			MaxIdleConns:        100,
			MaxIdleConnsPerHost: 20,
			IdleConnTimeout:     30 * time.Second,
			TLSHandshakeTimeout: 5 * time.Second,
			DisableKeepAlives:   false,
		},
	}

	return &FaviconService{
		esClient:   esClient,
		logger:     logger,
		faviconDir: faviconDir,
		httpClient: httpClient,
	}, nil
}

// ExtractFavicons extracts favicons for all IPs with web services
func (s *FaviconService) ExtractFavicons(ctx context.Context, maxWorkers int) error {
	// Get IPs with web services
	webServices, err := s.getIPsWithWebServices(ctx)
	if err != nil {
		return fmt.Errorf("failed to get IPs with web services: %w", err)
	}

	s.logger.Info("Found IPs with web services for favicon extraction", 
		zap.Int("count", len(webServices)))

	// Process IPs with worker pool
	var wg sync.WaitGroup
	semaphore := make(chan struct{}, maxWorkers)

	for _, ws := range webServices {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			wg.Add(1)
			go func(ip string, ports []string) {
				defer wg.Done()
				semaphore <- struct{}{}        // Acquire semaphore
				defer func() { <-semaphore }() // Release semaphore

				if err := s.extractFaviconsForIP(ctx, ip, ports); err != nil {
					s.logger.Warn("Failed to extract favicons for IP", 
						zap.String("ip", ip), 
						zap.Error(err))
				}
			}(ws.IP, ws.Ports)
		}
	}

	wg.Wait()
	return nil
}

// getIPsWithWebServices retrieves IPs that have web services (HTTP/HTTPS)
func (s *FaviconService) getIPsWithWebServices(ctx context.Context) ([]elasticsearch.WebServiceIP, error) {
	webServices, err := s.esClient.GetIPsWithWebServicesDetailed(s.config.Index)
	if err != nil {
		return nil, fmt.Errorf("failed to search for IPs with web services: %w", err)
	}

	return webServices, nil
}

// extractFaviconsForIP extracts favicons for all web service ports of an IP
func (s *FaviconService) extractFaviconsForIP(ctx context.Context, ip string, ports []string) error {
	for _, port := range ports {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			if err := s.extractFaviconForPort(ctx, ip, port); err != nil {
				s.logger.Warn("Failed to extract favicon for port",
					zap.String("ip", ip),
					zap.String("port", port),
					zap.Error(err))
				// Continue with other ports instead of failing completely
				continue
			}
		}
	}
	return nil
}

// extractFaviconForPort extracts favicon for a specific IP:port combination
func (s *FaviconService) extractFaviconForPort(ctx context.Context, ip, port string) error {
	// Determine protocol based on port
	protocol := "http"
	if port == "443" || port == "8443" {
		protocol = "https"
	}

	url := fmt.Sprintf("%s://%s:%s", protocol, ip, port)

	faviconHash, faviconURL, err := s.getFaviconHashWithRetry(url, 2) // Retry up to 2 times
	if err != nil {
		return fmt.Errorf("failed to get favicon hash for %s: %w", url, err)
	}

	if faviconHash != "" {
		// Update the document in Elasticsearch
		query := map[string]interface{}{
			"query": map[string]interface{}{
				"term": map[string]interface{}{
					"IP": ip,
				},
			},
		}

		documents, err := s.esClient.SearchFavicon(s.config.Index, query)
		if err != nil {
			return fmt.Errorf("failed to get document for update: %w", err)
		}

		if len(documents) == 0 {
			s.logger.Warn("No document found for IP", zap.String("ip", ip))
			return nil
		}

		// Update all documents for this IP (there might be multiple)
		for _, doc := range documents {
			updated := false
			// Update the specific port in the document
			for i, portInfo := range doc.Ports {
				if portInfo.Port == port {
					if doc.Ports[i].IconHash != faviconHash {
						doc.Ports[i].IconHash = faviconHash
						updated = true
					}
					break
				}
			}

			if updated {
				if err := s.esClient.UpdateDocument(s.config.Index, doc.ID, doc); err != nil {
					s.logger.Error("Failed to update document with favicon hash", 
						zap.String("ip", ip), 
						zap.String("port", port),
						zap.Error(err))
					continue
				}

				s.logger.Info("Successfully updated favicon hash",
					zap.String("ip", ip),
					zap.String("port", port),
					zap.String("icon_hash", faviconHash),
					zap.String("favicon_url", faviconURL))
			}
		}
	}

	return nil
}

// getFaviconHashWithRetry retrieves and hashes the favicon for a URL with retry logic
func (s *FaviconService) getFaviconHashWithRetry(urlStr string, maxRetries int) (string, string, error) {
	var lastErr error
	
	for attempt := 0; attempt <= maxRetries; attempt++ {
		if attempt > 0 {
			// Exponential backoff
			backoff := time.Duration(attempt*attempt) * time.Second
			time.Sleep(backoff)
		}
		
		faviconHash, faviconURL, err := s.getFaviconHash(urlStr)
		if err == nil {
			return faviconHash, faviconURL, nil
		}
		
		lastErr = err
		s.logger.Debug("Favicon fetch attempt failed", 
			zap.String("url", urlStr), 
			zap.Int("attempt", attempt+1),
			zap.Error(err))
	}
	
	return "", "", fmt.Errorf("failed after %d attempts: %w", maxRetries+1, lastErr)
}

// getFaviconHash retrieves and hashes the favicon for a URL
func (s *FaviconService) getFaviconHash(urlStr string) (string, string, error) {
	// First, try to get the favicon.ico directly
	parsedURL, err := url.Parse(urlStr)
	if err != nil {
		return "", "", fmt.Errorf("failed to parse URL: %w", err)
	}

	// Try default favicon.ico first (more reliable)
	defaultFaviconURL := fmt.Sprintf("%s://%s/favicon.ico", parsedURL.Scheme, parsedURL.Host)
	faviconData, err := s.fetchFavicon(defaultFaviconURL)
	if err == nil && len(faviconData) > 0 {
		hash := md5.Sum(faviconData)
		hashStr := hex.EncodeToString(hash[:])
		
		// Save favicon file
		if err := s.saveFavicon(hashStr, faviconData); err != nil {
			s.logger.Warn("Failed to save favicon file", zap.Error(err))
		}
		
		return hashStr, defaultFaviconURL, nil
	}

	// If default favicon fails, try to parse HTML to find favicon link
	resp, err := s.httpClient.Get(urlStr)
	if err != nil {
		return "", "", fmt.Errorf("failed to fetch page: %w", err)
	}
	defer resp.Body.Close()

	// Parse HTML to find favicon link
	faviconURL, err := s.findFaviconURL(resp.Body, urlStr)
	if err != nil {
		return "", "", fmt.Errorf("failed to find favicon URL: %w", err)
	}

	if faviconURL == "" {
		return "", "", fmt.Errorf("no favicon found")
	}

	// Download favicon
	faviconData, err = s.fetchFavicon(faviconURL)
	if err != nil {
		return "", "", fmt.Errorf("failed to fetch favicon: %w", err)
	}

	if len(faviconData) == 0 {
		return "", "", fmt.Errorf("empty favicon data")
	}

	// Calculate hash
	hash := md5.Sum(faviconData)
	hashStr := hex.EncodeToString(hash[:])

	// Save favicon file
	if err := s.saveFavicon(hashStr, faviconData); err != nil {
		s.logger.Warn("Failed to save favicon file", zap.Error(err))
	}

	return hashStr, faviconURL, nil
}

// fetchFavicon fetches favicon data from a URL
func (s *FaviconService) fetchFavicon(urlStr string) ([]byte, error) {
	req, err := http.NewRequest("GET", urlStr, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	// Set reasonable headers
	req.Header.Set("User-Agent", "Mozilla/5.0 (compatible; Axiom2FaviconBot/1.0)")
	req.Header.Set("Accept", "image/x-icon,image/*,*/*")

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch favicon: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("non-200 status code: %d", resp.StatusCode)
	}

	// Read favicon data
	faviconData, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read favicon data: %w", err)
	}

	return faviconData, nil
}

// saveFavicon saves favicon data to disk
func (s *FaviconService) saveFavicon(hash string, data []byte) error {
	faviconPath := filepath.Join(s.faviconDir, fmt.Sprintf("%s.ico", hash))
	return os.WriteFile(faviconPath, data, 0644)
}

// findFaviconURL finds the favicon URL in HTML content
func (s *FaviconService) findFaviconURL(body io.Reader, baseURL string) (string, error) {
	doc, err := html.Parse(body)
	if err != nil {
		return "", fmt.Errorf("failed to parse HTML: %w", err)
	}

	var faviconURL string
	var findFavicon func(*html.Node)
	findFavicon = func(n *html.Node) {
		if n.Type == html.ElementNode && n.Data == "link" {
			var rel, href string
			for _, attr := range n.Attr {
				if attr.Key == "rel" {
					rel = attr.Val
				} else if attr.Key == "href" {
					href = attr.Val
				}
			}

			if (rel == "icon" || rel == "shortcut icon" || strings.Contains(rel, "icon")) && href != "" {
				// Resolve relative URL
				if !strings.HasPrefix(href, "http") {
					parsedBase, _ := url.Parse(baseURL)
					parsedHref, _ := url.Parse(href)
					faviconURL = parsedBase.ResolveReference(parsedHref).String()
				} else {
					faviconURL = href
				}
				return // Found favicon, stop searching
			}
		}

		for c := n.FirstChild; c != nil; c = c.NextSibling {
			findFavicon(c)
		}
	}

	findFavicon(doc)
	return faviconURL, nil
}

// GetFaviconByHash retrieves a favicon file by its hash
func (s *FaviconService) GetFaviconByHash(hash string) ([]byte, error) {
	faviconPath := filepath.Join(s.faviconDir, fmt.Sprintf("%s.ico", hash))
	return os.ReadFile(faviconPath)
}

// StartFaviconWorker starts a background worker for favicon extraction
func (s *FaviconService) StartFaviconWorker(ctx context.Context, interval time.Duration, maxWorkers int) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	s.logger.Info("Starting favicon extraction worker", 
		zap.Duration("interval", interval),
		zap.Int("max_workers", maxWorkers))

	for {
		select {
		case <-ctx.Done():
			s.logger.Info("Stopping favicon extraction worker")
			return
		case <-ticker.C:
			startTime := time.Now()
			s.logger.Info("Starting favicon extraction cycle")
			
			if err := s.ExtractFavicons(ctx, maxWorkers); err != nil {
				s.logger.Error("Favicon extraction failed", zap.Error(err))
			}
			
			s.logger.Info("Completed favicon extraction cycle", 
				zap.Duration("duration", time.Since(startTime)))
		}
	}
}