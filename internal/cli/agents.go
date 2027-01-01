package cli

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// AgentDef represents a discovered custom agent definition markdown file.
type AgentDef struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
	Source      string `json:"source"`
	Body        string `json:"-"`
}

func parseAgentFile(path string) (AgentDef, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return AgentDef{}, err
	}
	content := strings.ReplaceAll(string(data), "\r\n", "\n")
	base := strings.TrimSuffix(filepath.Base(path), filepath.Ext(path))
	def := AgentDef{
		Name:   base,
		Source: path,
		Body:   strings.TrimSpace(content),
	}

	if strings.HasPrefix(content, "---\n") {
		rest := content[4:]
		if end := strings.Index(rest, "\n---\n"); end != -1 {
			fm := rest[:end]
			def.Body = strings.TrimSpace(rest[end+5:])
			parseFrontmatter(fm, &def)
		} else if strings.HasSuffix(rest, "\n---") {
			fm := rest[:len(rest)-4]
			def.Body = ""
			parseFrontmatter(fm, &def)
		}
	}
	if def.Name == "" {
		def.Name = base
	}
	return def, nil
}

func parseFrontmatter(fm string, def *AgentDef) {
	lines := strings.Split(fm, "\n")
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		key, val, ok := strings.Cut(trimmed, ":")
		if !ok {
			continue
		}
		key = strings.TrimSpace(key)
		val = strings.TrimSpace(val)
		val = strings.Trim(val, `"'`)
		switch key {
		case "name":
			if val != "" {
				def.Name = val
			}
		case "description":
			def.Description = val
		}
	}
}

func collectAgentsFromDir(dir string, seen map[string]struct{}, out *[]AgentDef) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Name() < entries[j].Name()
	})
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".md") {
			continue
		}
		path := filepath.Join(dir, e.Name())
		def, err := parseAgentFile(path)
		if err != nil {
			continue
		}
		key := strings.ToLower(def.Name)
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		*out = append(*out, def)
	}
}

func collectPluginAgents(pluginsDir string, seen map[string]struct{}, out *[]AgentDef) {
	entries, err := os.ReadDir(pluginsDir)
	if err != nil {
		return
	}
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Name() < entries[j].Name()
	})
	for _, e := range entries {
		pluginPath := filepath.Join(pluginsDir, e.Name())
		if !e.IsDir() {
			info, err := os.Stat(pluginPath)
			if err != nil || !info.IsDir() {
				continue
			}
		}
		collectAgentsFromDir(filepath.Join(pluginPath, "agents"), seen, out)
	}
}

// DiscoverAgents returns available custom agents ordered by Antigravity precedence:
// workspace ancestor customization roots -> global config -> global plugins.
func DiscoverAgents(workspace, homeDir string) []AgentDef {
	var out []AgentDef
	seen := make(map[string]struct{})
	rootNames := []string{".agents", ".agent", "_agents", "_agent"}

	if workspace != "" {
		h := homeDir
		if h == "" {
			h, _ = os.UserHomeDir()
		}
		dir, err := filepath.Abs(expandHubPath(workspace, h))
		if err == nil {
			for {
				for _, rn := range rootNames {
					base := filepath.Join(dir, rn)
					collectAgentsFromDir(filepath.Join(base, "agents"), seen, &out)
					collectPluginAgents(filepath.Join(base, "plugins"), seen, &out)
				}
				if _, err := os.Stat(filepath.Join(dir, ".git")); err == nil {
					break
				}
				parent := filepath.Dir(dir)
				if parent == dir {
					break
				}
				dir = parent
			}
		}
	}

	if homeDir != "" {
		cfg := filepath.Join(homeDir, ".gemini", "config")
		collectAgentsFromDir(filepath.Join(cfg, "agents"), seen, &out)
		collectPluginAgents(filepath.Join(cfg, "plugins"), seen, &out)
	}

	return out
}

// ResolveAgent loads a custom agent definition by file path or discovered name.
func ResolveAgent(nameOrPath, workspace, homeDir string) (AgentDef, error) {
	needle := strings.TrimSpace(nameOrPath)
	if needle == "" {
		return AgentDef{}, nil
	}
	if strings.ContainsRune(needle, '/') || strings.HasPrefix(needle, "~") || strings.HasSuffix(needle, ".md") {
		p := expandHubPath(needle, homeDir)
		def, err := parseAgentFile(p)
		if err != nil {
			return AgentDef{}, fmt.Errorf("load agent %q: %w", needle, err)
		}
		return def, nil
	}
	agents := DiscoverAgents(workspace, homeDir)
	for _, a := range agents {
		if a.Name == needle {
			return a, nil
		}
	}
	for _, a := range agents {
		if strings.EqualFold(a.Name, needle) {
			return a, nil
		}
	}
	return AgentDef{}, fmt.Errorf("unknown agent %q. Run 'agent-ctl agents' to list available agents", needle)
}

func applyAgentToPrompt(agent AgentDef, prompt string) string {
	if agent.Body == "" {
		return prompt
	}
	block := fmt.Sprintf("<agent_instructions name=%q>\n%s\n</agent_instructions>", agent.Name, agent.Body)
	if strings.TrimSpace(prompt) == "" {
		return block
	}
	return block + "\n\n" + prompt
}

func applyAgentToSystem(agent AgentDef, system string) string {
	if agent.Body == "" {
		return system
	}
	if strings.TrimSpace(system) == "" {
		return agent.Body
	}
	return agent.Body + "\n\n" + system
}
