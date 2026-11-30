package stratabox

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// OCIRuntimeConfig represents runtime defaults extracted from an OCI image config.
type OCIRuntimeConfig struct {
	Env          map[string]string `json:"env,omitempty"`
	WorkingDir   string            `json:"working_dir,omitempty"`
	User         string            `json:"user,omitempty"`
	Entrypoint   []string          `json:"entrypoint,omitempty"`
	Cmd          []string          `json:"cmd,omitempty"`
	Labels       map[string]string `json:"labels,omitempty"`
	Architecture string            `json:"architecture,omitempty"`
	OS           string            `json:"os,omitempty"`
}

// UnmarshalJSON decodes OCIRuntimeConfig, accepting either map[string]string or
// []string ("KEY=VALUE") for the env field.
func (c *OCIRuntimeConfig) UnmarshalJSON(data []byte) error {
	var raw struct {
		Env          json.RawMessage   `json:"env"`
		WorkingDir   string            `json:"working_dir"`
		User         string            `json:"user"`
		Entrypoint   []string          `json:"entrypoint"`
		Cmd          []string          `json:"cmd"`
		Labels       map[string]string `json:"labels"`
		Architecture string            `json:"architecture"`
		OS           string            `json:"os"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	parsedEnv := map[string]string{}
	if len(raw.Env) > 0 && string(raw.Env) != "null" {
		if err := json.Unmarshal(raw.Env, &parsedEnv); err != nil {
			var listEnv []string
			if err2 := json.Unmarshal(raw.Env, &listEnv); err2 != nil {
				return fmt.Errorf("stratabox: decode oci_config.env: %w", err)
			}
			parsedEnv = make(map[string]string, len(listEnv))
			for _, entry := range listEnv {
				k, v, ok := strings.Cut(entry, "=")
				if ok && k != "" {
					parsedEnv[k] = v
				} else if !ok && entry != "" {
					parsedEnv[entry] = ""
				}
			}
		}
	}
	labels := raw.Labels
	if labels == nil {
		labels = map[string]string{}
	}
	ep := raw.Entrypoint
	if ep == nil {
		ep = []string{}
	}
	cmd := raw.Cmd
	if cmd == nil {
		cmd = []string{}
	}
	*c = OCIRuntimeConfig{
		Env:          parsedEnv,
		WorkingDir:   raw.WorkingDir,
		User:         raw.User,
		Entrypoint:   ep,
		Cmd:          cmd,
		Labels:       labels,
		Architecture: raw.Architecture,
		OS:           raw.OS,
	}
	return nil
}

// LayerInfo describes an immutable layer in StrataBox's catalog.
type LayerInfo struct {
	LayerID   string            `json:"layer_id"`
	Kind      LayerKind         `json:"kind"`
	SizeBytes uint64            `json:"size_bytes"`
	SHA256    string            `json:"sha256"`
	EdgeIDs   []string          `json:"edge_ids"`
	OCIConfig *OCIRuntimeConfig `json:"oci_config,omitempty"`
}

// ImportOCILayerRequest configures Client.ImportOCILayer (POST /v1/layers/import_oci).
type ImportOCILayerRequest struct {
	LayerID       string
	Source        string
	ImageRef      string
	MultiDevice   bool
	Overwrite     *bool
	PullIfMissing *bool
	Timeout       time.Duration
}

type importOCILayerWire struct {
	LayerID       string `json:"layer_id"`
	Source        string `json:"source"`
	ImageRef      string `json:"image_ref,omitempty"`
	MultiDevice   bool   `json:"multi_device"`
	Overwrite     bool   `json:"overwrite"`
	PullIfMissing bool   `json:"pull_if_missing"`
}

// ListLayersFilter filters layers returned by Client.ListLayers.
type ListLayersFilter struct {
	Kind   LayerKind
	Prefix string
}

type listLayersResponse struct {
	Layers []LayerInfo `json:"layers"`
}

type uploadLayerWire struct {
	LayerID    string    `json:"layer_id"`
	Kind       LayerKind `json:"kind"`
	ArchiveB64 string    `json:"archive_b64"`
	Overwrite  bool      `json:"overwrite"`
}

// DeleteLayerResult reports deletion outcome across edges.
type DeleteLayerResult struct {
	LayerID      string   `json:"layer_id"`
	Deleted      bool     `json:"deleted"`
	DeletedEdges []string `json:"deleted_edges"`
}
