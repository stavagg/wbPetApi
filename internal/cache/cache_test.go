package cache_test

import (
	"testing"
	"time"

	"github.com/stavagg/wbPetApi/internal/cache"
	"github.com/stavagg/wbPetApi/pkg/models"
	"github.com/stretchr/testify/assert"
)

func TestCache_SetGet(t *testing.T) {
	c := cache.NewWithParams(10, time.Minute)
	defer c.Close()

	o := models.Order{OrderUID: "x"}
	c.Set("x", o)
	got, hit := c.Get("x")
	assert.True(t, hit)
	assert.Equal(t, o, got)
}

func TestCache_LRU_Eviction(t *testing.T) {
	c := cache.NewWithParams(2, time.Minute)
	defer c.Close()

	c.Set("a", models.Order{OrderUID: "a"})
	c.Set("b", models.Order{OrderUID: "b"})
	c.Set("c", models.Order{OrderUID: "c"}) // should evict "a"

	_, hitA := c.Get("a")
	assert.False(t, hitA)
	_, hitB := c.Get("b")
	assert.True(t, hitB)
	_, hitC := c.Get("c")
	assert.True(t, hitC)
}

func TestCache_TTL_Eviction(t *testing.T) {
	c := cache.NewWithParams(10, 10*time.Millisecond)
	defer c.Close()

	c.Set("z", models.Order{OrderUID: "z"})
	time.Sleep(20 * time.Millisecond)
	_, hit := c.Get("z")
	assert.False(t, hit)
}
