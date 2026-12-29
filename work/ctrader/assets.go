package ctrader

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

func (c *Client) assetFile() string {
	return filepath.Join(c.AssetCacheDir, fmt.Sprintf("assets-%t-%d.json", c.Creds.Demo, c.Creds.AccountID))
}

func (c *Client) readAssets() []Asset {
	if c.AssetCacheDir == "" {
		return nil
	}
	file := c.assetFile()
	st, err := os.Stat(file)
	if err != nil || time.Since(st.ModTime()) > 24*time.Hour {
		return nil
	}
	b, err := os.ReadFile(file)
	var assets []Asset
	if err != nil || json.Unmarshal(b, &assets) != nil {
		return nil
	}
	return assets
}

func (c *Client) saveAssets(assets []Asset) {
	if c.AssetCacheDir == "" || len(assets) == 0 {
		return
	}
	b, err := json.Marshal(assets)
	if err == nil && os.MkdirAll(c.AssetCacheDir, 0700) == nil {
		_ = os.WriteFile(c.assetFile(), b, 0600)
	}
}
