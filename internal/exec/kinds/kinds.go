package kinds

import (
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/querykind"
)

// Kinds returns every query kind exec registers, each over handle.
func Kinds(handle *gorm.DB) []querykind.Kind {
	return []querykind.Kind{NewFetchKind(handle)}
}
