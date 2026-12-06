// Twin: omp-agy-direct relay/cmd/agynative/catalog.go; keep the two in step.
// Differences: exported names, and Catalogs takes the fetch as a function
// because the gateway sends it through each account's own client.

package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
)

// SKU is one upstream wire model from fetchAvailableModels. Only suffixed
// per-effort IDs exist upstream ("gemini-4-neon-high"); the bare family name
// answers 404.
type SKU struct {
	ID              string
	DisplayName     string
	ModelEnum       string
	MaxTokens       int
	MaxOutputTokens int
	ThinkingLevel   int  // 1 low, 2 medium, 3 high, 100 xhigh; 0 when the SKU takes a budget
	ThinkingBudget  *int // sent when no level is advertised
	SupportsImages  bool
}

// Family is the single-name model exposed to clients; an effort picks a SKU.
type Family struct {
	ID      string
	Name    string
	Efforts []string
	Default string
	Tiers   map[string]*SKU
}

// Catalog is one account's fetchAvailableModels answer.
type Catalog struct {
	SKUs      map[string]*SKU
	Families  []*Family
	byFamily  map[string]*Family
	Raw       json.RawMessage
	FetchedAt time.Time
}

// ParseCatalog reads fetchAvailableModels. The single-name roster is the
// answer's own `groupedModels`: each family lists the thinking suffixes whose
// SKU is `<family>-<suffix>`. Families are ordered as agy's model picker
// orders them (`agentModelSorts`), and a family's default effort is the one
// agy itself defaults to (`defaultAgentModelId`) when it names that family.
//
// Models outside `groupedModels` (the Orchestrator entries, image and helper
// models) are not offered: no agy request for them has been captured, so their
// generationConfig is unknown.
func ParseCatalog(raw []byte) (*Catalog, error) {
	var payload struct {
		Models map[string]struct {
			DisplayName     string `json:"displayName"`
			Model           string `json:"model"`
			MaxTokens       int    `json:"maxTokens"`
			MaxOutputTokens int    `json:"maxOutputTokens"`
			ThinkingLevel   int    `json:"thinkingLevel"`
			ThinkingBudget  *int   `json:"thinkingBudget"`
			SupportsImages  bool   `json:"supportsImages"`
		} `json:"models"`
		GroupedModels map[string]struct {
			DisplayName string `json:"displayName"`
			Levels      []struct {
				Suffix string `json:"thinkingSuffix"`
			} `json:"supportedThinkingLevels"`
		} `json:"groupedModels"`
		DefaultAgentModelID string `json:"defaultAgentModelId"`
		AgentModelSorts     []struct {
			Groups []struct {
				ModelIDs []string `json:"modelIds"`
			} `json:"groups"`
		} `json:"agentModelSorts"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil, fmt.Errorf("decode fetchAvailableModels: %w", err)
	}
	c := &Catalog{
		SKUs:      make(map[string]*SKU, len(payload.Models)),
		byFamily:  map[string]*Family{},
		Raw:       raw,
		FetchedAt: time.Now(),
	}
	for id, m := range payload.Models {
		c.SKUs[id] = &SKU{
			ID: id, DisplayName: m.DisplayName, ModelEnum: m.Model,
			MaxTokens: m.MaxTokens, MaxOutputTokens: m.MaxOutputTokens,
			ThinkingLevel: m.ThinkingLevel, ThinkingBudget: m.ThinkingBudget,
			SupportsImages: m.SupportsImages,
		}
	}

	rank := map[string]int{}
	for _, sorting := range payload.AgentModelSorts {
		for _, group := range sorting.Groups {
			for _, id := range group.ModelIDs {
				if _, seen := rank[id]; !seen {
					rank[id] = len(rank)
				}
			}
		}
	}
	familyRank := map[string]int{}
	for id, grouped := range payload.GroupedModels {
		f := &Family{ID: id, Name: grouped.DisplayName, Tiers: map[string]*SKU{}}
		best := len(rank)
		for _, level := range grouped.Levels {
			s := c.SKUs[id+"-"+level.Suffix]
			if !s.offered() {
				continue
			}
			f.Tiers[level.Suffix] = s
			f.Efforts = append(f.Efforts, level.Suffix)
			if r, ok := rank[s.ID]; ok && r < best {
				best = r
			}
			if s.ID == payload.DefaultAgentModelID {
				f.Default = level.Suffix
			}
		}
		if len(f.Efforts) == 0 {
			continue
		}
		if f.Name == "" {
			f.Name = id
		}
		if f.Default == "" {
			f.Default = f.Efforts[0]
			if f.Tiers["medium"] != nil {
				f.Default = "medium"
			}
		}
		familyRank[id] = best
		c.byFamily[id] = f
		c.Families = append(c.Families, f)
	}
	// A picker model with a single effort has no `groupedModels` entry
	// ("gpt-oss-120b-medium"); it is offered under its base name too.
	for id, r := range rank {
		s := c.SKUs[id]
		base, effort, ok := cutEffortSuffix(id)
		if !ok || !s.offered() || c.byFamily[base] != nil {
			continue
		}
		if s.ThinkingLevel == 0 && s.ThinkingBudget == nil {
			continue
		}
		name := s.DisplayName
		if i := strings.LastIndex(name, " ("); i > 0 {
			name = name[:i]
		}
		f := &Family{ID: base, Name: name, Efforts: []string{effort}, Default: effort, Tiers: map[string]*SKU{effort: s}}
		familyRank[base] = r
		c.byFamily[base] = f
		c.Families = append(c.Families, f)
	}
	sort.Slice(c.Families, func(i, j int) bool {
		a, b := c.Families[i], c.Families[j]
		if familyRank[a.ID] != familyRank[b.ID] {
			return familyRank[a.ID] < familyRank[b.ID]
		}
		return a.ID < b.ID
	})
	return c, nil
}

// offered reports whether a SKU can be sent: agy needs its model enum and
// output limit.
func (s *SKU) offered() bool {
	return s != nil && s.ModelEnum != "" && s.MaxOutputTokens != 0
}

// effortOrder ranks the thinking efforts agy offers, lowest first.
var effortOrder = []string{"low", "medium", "high", "xhigh"}

// cutEffortSuffix splits "gpt-oss-120b-medium" into its base and effort.
func cutEffortSuffix(id string) (base, effort string, ok bool) {
	for _, effort := range effortOrder {
		if base, ok := strings.CutSuffix(id, "-"+effort); ok && base != "" {
			return base, effort, true
		}
	}
	return "", "", false
}

func modelKey(model string) string {
	return strings.TrimPrefix(strings.TrimSpace(model), "models/")
}

// Offers returns the SKU with this exact ID when the account may send it.
func (c *Catalog) Offers(id string) *SKU {
	if c == nil {
		return nil
	}
	if s := c.SKUs[modelKey(id)]; s.offered() {
		return s
	}
	return nil
}

// Family returns the single-name family, nil when the account has none.
func (c *Catalog) Family(id string) *Family {
	if c == nil {
		return nil
	}
	return c.byFamily[modelKey(id)]
}

// Resolve maps a client model and effort to the SKU sent upstream. An exact
// SKU ID is honored as given; a family name takes the requested effort, or the
// family default when none is given.
func (c *Catalog) Resolve(model, effort string) (*SKU, error) {
	model = modelKey(model)
	effort = strings.ToLower(strings.TrimSpace(effort))
	if f := c.byFamily[model]; f != nil {
		if effort == "" {
			effort = f.Default
		}
		if s := f.Tiers[effort]; s != nil {
			return s, nil
		}
		return nil, fmt.Errorf("model %q has no %q effort (available: %s)", model, effort, strings.Join(f.Efforts, ", "))
	}
	if s := c.SKUs[model]; s != nil && s.ModelEnum != "" {
		return s, nil
	}
	return nil, fmt.Errorf("model %q is not offered to this account", model)
}

// ResolveNearest is Resolve for an effort read from the request body: a family
// lacking that effort takes its nearest one, preferring a lower effort.
func (c *Catalog) ResolveNearest(model, effort string) (*SKU, error) {
	if f := c.byFamily[modelKey(model)]; f != nil && f.Tiers[effort] == nil {
		effort = f.NearestEffort(effort)
	}
	return c.Resolve(model, effort)
}

// NearestEffort is the family's effort closest to effort, preferring a lower
// one; an unknown effort yields the family default.
func (f *Family) NearestEffort(effort string) string {
	at := slices.Index(effortOrder, effort)
	if at < 0 {
		return f.Default
	}
	for i := at - 1; i >= 0; i-- {
		if f.Tiers[effortOrder[i]] != nil {
			return effortOrder[i]
		}
	}
	for i := at + 1; i < len(effortOrder); i++ {
		if f.Tiers[effortOrder[i]] != nil {
			return effortOrder[i]
		}
	}
	return f.Default
}

// CatalogTTL is how long a catalog is served before it is fetched again.
const CatalogTTL = 10 * time.Minute

// Catalogs caches one catalog per account.
type Catalogs struct {
	ttl   time.Duration
	mu    sync.Mutex
	items map[string]*Catalog
}

// NewCatalogs returns an empty cache whose entries are refetched after CatalogTTL.
func NewCatalogs() *Catalogs {
	return &Catalogs{ttl: CatalogTTL, items: map[string]*Catalog{}}
}

// Get returns the account's catalog, refetching after the TTL. A failed
// refetch serves the previous catalog; with none cached the error surfaces.
func (cs *Catalogs) Get(ctx context.Context, key string, fetch func(context.Context) ([]byte, error)) (*Catalog, error) {
	cs.mu.Lock()
	cached := cs.items[key]
	cs.mu.Unlock()
	if cached != nil && time.Since(cached.FetchedAt) < cs.ttl {
		return cached, nil
	}
	raw, err := fetch(ctx)
	var fresh *Catalog
	if err == nil {
		fresh, err = ParseCatalog(raw)
	}
	if err != nil {
		if cached != nil {
			return cached, nil
		}
		return nil, err
	}
	cs.mu.Lock()
	cs.items[key] = fresh
	cs.mu.Unlock()
	return fresh, nil
}

// Store caches a fetchAvailableModels answer obtained elsewhere.
func (cs *Catalogs) Store(key string, raw []byte) (*Catalog, error) {
	fresh, err := ParseCatalog(raw)
	if err != nil {
		return nil, err
	}
	cs.mu.Lock()
	cs.items[key] = fresh
	cs.mu.Unlock()
	return fresh, nil
}

// Peek returns the cached catalog however old, nil when there is none.
func (cs *Catalogs) Peek(key string) *Catalog {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	return cs.items[key]
}

// Drop forgets the account's catalog.
func (cs *Catalogs) Drop(key string) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	delete(cs.items, key)
}
