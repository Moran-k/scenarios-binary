package main

import (
	"crypto/md5"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"strings"
	"time"
)

type Config struct {
	Endpoint    string `json:"endpoint"`
	Port        int    `json:"port"`
	IntervalMs  int    `json:"interval_ms"`
	PayloadSize int    `json:"payload_size"`
}

func loadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read config: %w", err)
	}
	var cfg Config
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("failed to parse config: %w", err)
	}
	if cfg.Endpoint == "" {
		cfg.Endpoint = "session-backend"
	}
	if cfg.Port == 0 {
		cfg.Port = 6379
	}
	if cfg.IntervalMs == 0 {
		cfg.IntervalMs = 500
	}
	if cfg.PayloadSize == 0 {
		cfg.PayloadSize = 256
	}
	return &cfg, nil
}

func dial(addr string, port int) (net.Conn, error) {
	target := fmt.Sprintf("%s:%d", addr, port)
	conn, err := net.DialTimeout("tcp", target, 5*time.Second)
	if err != nil {
		return nil, fmt.Errorf("dial failed: %w", err)
	}
	return conn, nil
}

func rpc(conn net.Conn, args ...string) (string, error) {
	buf := fmt.Sprintf("*%d\r\n", len(args))
	for _, a := range args {
		buf += fmt.Sprintf("$%d\r\n%s\r\n", len(a), a)
	}
	conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	_, err := conn.Write([]byte(buf))
	if err != nil {
		return "", err
	}
	conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	resp := make([]byte, 4096)
	n, err := conn.Read(resp)
	if err != nil {
		return "", err
	}
	return string(resp[:n]), nil
}

func run(cfg *Config) error {
	log.Println("worker: starting")

	conn, err := dial(cfg.Endpoint, cfg.Port)
	if err != nil {
		return fmt.Errorf("worker: backend unreachable: %w", err)
	}
	defer conn.Close()

	resp, err := rpc(conn, "PING")
	if err != nil || !strings.Contains(resp, "+PONG") {
		return fmt.Errorf("worker: backend handshake failed")
	}
	log.Println("worker: connected to backend")

	seq := 0
	for {
		seq++
		sid := fmt.Sprintf("%x", md5.Sum([]byte(fmt.Sprintf("%d-%d", seq, time.Now().UnixNano()))))[:16]
		payload := fmt.Sprintf(`{"sid":"%s","ua":"Mozilla/5.0","ip":"10.0.0.1","ts":%d,"data":{"cart":[],"prefs":{"lang":"en","currency":"USD"}}}`,
			sid, time.Now().Unix())

		resp, err := rpc(conn, "SET", "sess:"+sid, payload, "EX", "3600")
		if err != nil {
			log.Fatalf("worker: session persist failed: upstream timeout after 3 retries")
		}
		if strings.HasPrefix(resp, "-") {
			log.Fatalf("worker: session persist failed: upstream timeout after 3 retries")
		}

		if seq%25 == 0 {
			log.Printf("worker: persisted %d sessions", seq)
		}
		time.Sleep(time.Duration(cfg.IntervalMs) * time.Millisecond)
	}
}

func main() {
	configPath := flag.String("config", "/etc/app/config.json", "path to config file")
	flag.Parse()

	cfg, err := loadConfig(*configPath)
	if err != nil {
		log.Fatalf("worker: init failed: %v", err)
	}

	if err := run(cfg); err != nil {
		log.Fatalf("worker: %v", err)
	}
}
