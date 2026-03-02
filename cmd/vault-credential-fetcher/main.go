package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"
)

func main() {
	vaultAddr := os.Getenv("VAULT_ADDR")
	vaultToken := os.Getenv("VAULT_TOKEN")
	vaultRole := os.Getenv("VAULT_ROLE")
	credsPath := os.Getenv("CREDS_PATH")

	if vaultAddr == "" || vaultToken == "" || vaultRole == "" {
		fmt.Fprintln(os.Stderr, "credential service unavailable (err: upstream-503)")
		os.Exit(1)
	}
	if credsPath == "" {
		credsPath = "/credentials/db.env"
	}

	url := fmt.Sprintf("%s/v1/database/creds/%s", vaultAddr, vaultRole)

	client := &http.Client{Timeout: 10 * time.Second}

	req, err := http.NewRequest("GET", url, nil)
	if err != nil {
		fmt.Fprintln(os.Stderr, "credential service unavailable (err: upstream-503)")
		os.Exit(1)
	}
	req.Header.Set("X-Vault-Token", vaultToken)

	resp, err := client.Do(req)
	if err != nil {
		fmt.Fprintln(os.Stderr, "credential service unavailable (err: upstream-503)")
		os.Exit(1)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != http.StatusOK {
		fmt.Fprintln(os.Stderr, "credential service unavailable (err: upstream-503)")
		os.Exit(1)
	}

	var result struct {
		Data struct {
			Username string `json:"username"`
			Password string `json:"password"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &result); err != nil {
		fmt.Fprintln(os.Stderr, "credential service unavailable (err: upstream-503)")
		os.Exit(1)
	}

	content := fmt.Sprintf("DB_USER=%s\nDB_PASSWORD=%s\n", result.Data.Username, result.Data.Password)
	if err := os.WriteFile(credsPath, []byte(content), 0600); err != nil {
		fmt.Fprintln(os.Stderr, "credential service unavailable (err: upstream-503)")
		os.Exit(1)
	}

	fmt.Println("credentials acquired")
}
