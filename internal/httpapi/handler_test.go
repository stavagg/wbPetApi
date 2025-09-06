package httpapi_test

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"

	cachemocks "github.com/stavagg/wbPetApi/internal/cache/mocks"
	"github.com/stavagg/wbPetApi/internal/httpapi"
	repoMocks "github.com/stavagg/wbPetApi/internal/repository/mocks"
	"github.com/stavagg/wbPetApi/pkg/models"
)

func TestGetOrder_CacheHit(t *testing.T) {
	order := models.Order{OrderUID: "uid1", Locale: "en"}

	cacheMock := new(cachemocks.OrderCache)
	repoMock := new(repoMocks.OrderRepository)

	cacheMock.
		On("Get", "uid1").
		Return(order, true).
		Once()

	req := httptest.NewRequest(http.MethodGet, "/order/uid1", nil)
	rr := httptest.NewRecorder()
	mux := http.NewServeMux()
	httpapi.RegisterRoutes(mux, repoMock, cacheMock)
	mux.ServeHTTP(rr, req)

	assert.Equal(t, http.StatusOK, rr.Code)
	var resp models.Order
	err := json.Unmarshal(rr.Body.Bytes(), &resp)
	assert.NoError(t, err)
	assert.Equal(t, order, resp)

	cacheMock.AssertExpectations(t)
	repoMock.AssertNotCalled(t, "GetOrder", mock.Anything, mock.Anything)
}

func TestGetOrder_CacheMiss_DBHit(t *testing.T) {
	order := models.Order{OrderUID: "uid2", Locale: "ru"}

	cacheMock := new(cachemocks.OrderCache)
	repoMock := new(repoMocks.OrderRepository)

	cacheMock.
		On("Get", "uid2").
		Return(models.Order{}, false).
		Once()
	repoMock.
		On("GetOrder", mock.Anything, "uid2").
		Return(order, nil).
		Once()
	cacheMock.
		On("Set", "uid2", order).
		Once()

	req := httptest.NewRequest(http.MethodGet, "/order/uid2", nil)
	rr := httptest.NewRecorder()
	mux := http.NewServeMux()
	httpapi.RegisterRoutes(mux, repoMock, cacheMock)
	mux.ServeHTTP(rr, req)

	assert.Equal(t, http.StatusOK, rr.Code)
	var resp models.Order
	err := json.Unmarshal(rr.Body.Bytes(), &resp)
	assert.NoError(t, err)
	assert.Equal(t, order, resp)

	cacheMock.AssertExpectations(t)
	repoMock.AssertExpectations(t)
}

func TestGetOrder_NotFound(t *testing.T) {
	cacheMock := new(cachemocks.OrderCache)
	repoMock := new(repoMocks.OrderRepository)

	cacheMock.
		On("Get", "uid3").
		Return(models.Order{}, false).
		Once()
	repoMock.
		On("GetOrder", mock.Anything, "uid3").
		Return(models.Order{}, errors.New("order not found")).
		Once()

	req := httptest.NewRequest(http.MethodGet, "/order/uid3", nil)
	rr := httptest.NewRecorder()
	mux := http.NewServeMux()
	httpapi.RegisterRoutes(mux, repoMock, cacheMock)
	mux.ServeHTTP(rr, req)

	assert.Equal(t, http.StatusNotFound, rr.Code)
	cacheMock.AssertExpectations(t)
	repoMock.AssertExpectations(t)
}
