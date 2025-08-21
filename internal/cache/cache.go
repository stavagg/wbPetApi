package cache

import (
	"sync"

	"github.com/stavagg/wbPetApi/pkg/models"
)

type Cache struct {
	mu   sync.RWMutex
	data map[string]models.Order
}

func New() *Cache {
	return &Cache{data: make(map[string]models.Order)}
}

func (c *Cache) Get(key string) (models.Order, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	o, ok := c.data[key]
	return o, ok
}

func (c *Cache) Set(key string, o models.Order) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.data[key] = o
}
