package host

import (
	"github.com/vislake/speed/pkg/core"

	"github.com/wangzw/deepflow/internal/train"
	trainassembly "github.com/wangzw/deepflow/internal/train/assembly"
)

// wireTrain returns the train module, which has no setting and no glue.
func wireTrain(wireInput) ([]core.Module, error) {
	return []core.Module{trainassembly.Module(train.Options{})}, nil
}
