package kling

import (
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/HuangYuChuh/difflo/internal/mcpclient"
)

// DefaultCapabilityCacheTTL controls how long who_am_i and tools/list results are cached per
// (account, binding, region, resource).
const DefaultCapabilityCacheTTL = 60 * time.Second

type capabilityCacheKey struct {
	account  string
	binding  string
	region   Region
	resource string
}

type whoAmICacheKey struct {
	account    string
	binding    string
	region     Region
	resource   string
	toolFilter string
}

type cachedWhoAmI struct {
	value     identity
	expiresAt time.Time
}

type cachedToolsList struct {
	tools     []mcpclient.ToolInfo
	expiresAt time.Time
}

type capabilityCache struct {
	mu        sync.Mutex
	ttl       time.Duration
	now       func() time.Time
	whoAmI    map[whoAmICacheKey]cachedWhoAmI
	toolsList map[capabilityCacheKey]cachedToolsList
}

func newCapabilityCache(ttl time.Duration, now func() time.Time) *capabilityCache {
	if ttl <= 0 {
		ttl = DefaultCapabilityCacheTTL
	}
	if now == nil {
		now = time.Now
	}
	return &capabilityCache{
		ttl:       ttl,
		now:       now,
		whoAmI:    make(map[whoAmICacheKey]cachedWhoAmI),
		toolsList: make(map[capabilityCacheKey]cachedToolsList),
	}
}

func (c *capabilityCache) currentTime() time.Time {
	if c == nil || c.now == nil {
		return time.Now()
	}
	return c.now()
}

func (c *capabilityCache) effectiveTTL() time.Duration {
	if c == nil || c.ttl <= 0 {
		return DefaultCapabilityCacheTTL
	}
	return c.ttl
}

func (c *capabilityCache) setClock(now func() time.Time) {
	if c == nil {
		return
	}
	c.mu.Lock()
	if now == nil {
		c.now = time.Now
	} else {
		c.now = now
	}
	c.mu.Unlock()
}

func (c *capabilityCache) setTTL(ttl time.Duration) {
	if c == nil {
		return
	}
	c.mu.Lock()
	if ttl <= 0 {
		c.ttl = DefaultCapabilityCacheTTL
	} else {
		c.ttl = ttl
	}
	c.mu.Unlock()
}

func makeToolFilterKey(tools []string) string {
	if len(tools) == 0 {
		return ""
	}
	sorted := slices.Clone(tools)
	slices.Sort(sorted)
	sorted = slices.Compact(sorted)
	return strings.Join(sorted, ",")
}

func cloneModelFields(fields []ModelField) []ModelField {
	if fields == nil {
		return nil
	}
	out := make([]ModelField, len(fields))
	for i, f := range fields {
		f.Types = slices.Clone(f.Types)
		out[i] = f
	}
	return out
}

func cloneIdentity(id identity) identity {
	out := identity{User: id.User}
	if id.Models != nil {
		out.Models = make(ModelCatalog, len(id.Models))
		for k, v := range id.Models {
			copied := v
			if v.Models != nil {
				copied.Models = make([]ModelSpec, len(v.Models))
				for i, m := range v.Models {
					m.Arguments = cloneModelFields(m.Arguments)
					m.Inputs = cloneModelFields(m.Inputs)
					copied.Models[i] = m
				}
			}
			out.Models[k] = copied
		}
	}
	return out
}

func (c *capabilityCache) getWhoAmI(key whoAmICacheKey) (identity, bool) {
	if c == nil {
		return identity{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.whoAmI[key]
	if !ok {
		return identity{}, false
	}
	if !c.currentTime().Before(entry.expiresAt) {
		delete(c.whoAmI, key)
		return identity{}, false
	}
	return cloneIdentity(entry.value), true
}

func (c *capabilityCache) setWhoAmI(key whoAmICacheKey, val identity) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.whoAmI[key] = cachedWhoAmI{
		value:     cloneIdentity(val),
		expiresAt: c.currentTime().Add(c.effectiveTTL()),
	}
}

func (c *capabilityCache) getToolsList(key capabilityCacheKey) ([]mcpclient.ToolInfo, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.toolsList[key]
	if !ok {
		return nil, false
	}
	if !c.currentTime().Before(entry.expiresAt) {
		delete(c.toolsList, key)
		return nil, false
	}
	return slices.Clone(entry.tools), true
}

func (c *capabilityCache) setToolsList(key capabilityCacheKey, tools []mcpclient.ToolInfo) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.toolsList[key] = cachedToolsList{
		tools:     slices.Clone(tools),
		expiresAt: c.currentTime().Add(c.effectiveTTL()),
	}
}

func (c *capabilityCache) invalidateAccount(account string) {
	if c == nil {
		return
	}
	if account == "" {
		c.invalidateAll()
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for k := range c.whoAmI {
		if k.account == account {
			delete(c.whoAmI, k)
		}
	}
	for k := range c.toolsList {
		if k.account == account {
			delete(c.toolsList, k)
		}
	}
}

func (c *capabilityCache) invalidateAll() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	clear(c.whoAmI)
	clear(c.toolsList)
}
