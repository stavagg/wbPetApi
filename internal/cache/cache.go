package cache

import (
	"container/list"
	"sync"
	"time"

	"github.com/stavagg/wbPetApi/pkg/models"
)

type OrderCache interface {
	Get(key string) (models.Order, bool)
	Set(key string, order models.Order)
	Delete(key string)
	Close()
}

type entry struct {
	key  string
	val  models.Order
	exp  time.Time
	elem *list.Element
}

type Cache struct {
	mu       sync.RWMutex
	items    map[string]*entry
	lru      *list.List
	maxItems int
	ttl      time.Duration
	quitCh   chan struct{}
}

func NewWithParams(maxItems int, ttl time.Duration) *Cache {
	c := &Cache{
		items:    make(map[string]*entry),
		lru:      list.New(),
		maxItems: maxItems,
		ttl:      ttl,
		quitCh:   make(chan struct{}),
	}
	go c.cleanup()
	return c
}

func New() *Cache {
	return NewWithParams(1000, 60*time.Minute)
}

func (c *Cache) Get(key string) (models.Order, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.items[key]; ok {
		if time.Now().After(e.exp) {
			c.removeEntry(e)
			return models.Order{}, false
		}
		c.lru.MoveToFront(e.elem)
		return e.val, true
	}
	return models.Order{}, false
}

func (c *Cache) Set(key string, v models.Order) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.items[key]; ok {
		e.val = v
		e.exp = time.Now().Add(c.ttl)
		c.lru.MoveToFront(e.elem)
		return
	}

	// вставка новой записи
	e := &entry{key: key, val: v, exp: time.Now().Add(c.ttl)}
	e.elem = c.lru.PushFront(e)
	c.items[key] = e

	// если превышен лимит — выкидываем из хвоста
	if c.maxItems > 0 && c.lru.Len() > c.maxItems {
		last := c.lru.Back()
		if last != nil {
			c.removeElement(last)
		}
	}
}

func (c *Cache) Delete(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.items[key]; ok {
		c.removeEntry(e)
	}
}

func (c *Cache) Close() {
	close(c.quitCh)
}

func (c *Cache) cleanup() {
	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			now := time.Now()
			c.mu.Lock()
			for k, e := range c.items {
				if now.After(e.exp) {
					c.removeEntry(e)
					delete(c.items, k)
				}
			}
			c.mu.Unlock()
		case <-c.quitCh:
			return
		}
	}
}

func (c *Cache) removeEntry(e *entry) {
	c.lru.Remove(e.elem)
	delete(c.items, e.key)
}

func (c *Cache) removeElement(elem *list.Element) {
	if elem == nil {
		return
	}
	e := elem.Value.(*entry)
	delete(c.items, e.key)
	c.lru.Remove(elem)
}
