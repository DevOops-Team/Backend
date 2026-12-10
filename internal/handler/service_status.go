package handler

import (
	"context"
	"net/http"

	"github.com/DevOops-Team/Backend/internal/model"
	"github.com/gin-gonic/gin"
)

type ServiceStatusReader interface {
	ReadServiceStatus(context.Context) (model.ServiceStatus, error)
}

func serviceStatus(sources []ServiceStatusReader) gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Header("Cache-Control", "no-store")
		if len(sources) != 1 || sources[0] == nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"code": "SERVICE_STATUS_UNAVAILABLE", "error": "서비스 상태를 확인하지 못했습니다."})
			return
		}
		status, err := sources[0].ReadServiceStatus(c.Request.Context())
		if err != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"code": "SERVICE_STATUS_UNAVAILABLE", "error": "서비스 상태를 확인하지 못했습니다."})
			return
		}
		c.JSON(http.StatusOK, status)
	}
}
