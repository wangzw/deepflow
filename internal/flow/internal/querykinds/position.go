package querykinds

import (
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/flow"
)

type positionRow struct {
	tenant.Model
	Project   string `gorm:"column:project_id"`
	Source    string
	Position  int64
	UpdatedAt time.Time
}

func positionKind() querykind.Kind {
	return table[positionRow]{
		name:        "flow.position",
		description: "How far the engine has read each source of inputs, per project and at the service level.",
		tables:      []string{"flow_positions"},
		fields: []querykind.Field{
			{Name: "project", Type: querykind.FieldID, Description: "project, empty at the service level"},
			{Name: "source", Type: querykind.FieldString, Description: "source of inputs"},
			{Name: "position", Type: querykind.FieldInteger, Description: "position read in the source"},
			{Name: "updated_at", Type: querykind.FieldTime, Description: "time the position last moved"},
		},
		filters: []filter{
			idFilter("project", "project_id", "project"),
			serviceLevelFilter(),
			textFilter("source", "source", "source of inputs", []string{
				string(flow.SourceLedger), string(flow.SourceExternal), string(flow.SourceTrain),
				string(flow.SourceAgent), string(flow.SourceOwn),
			}),
		},
		key:   []keyColumn{textKey("project_id"), textKey("source")},
		keyOf: func(r positionRow) []string { return []string{r.Project, r.Source} },
		summary: func(r positionRow) (string, string, time.Time) {
			return r.Source + " of " + projectLabel(r.Project), "", r.UpdatedAt
		},
		record: func(r positionRow) querykind.Record {
			return querykind.Record{
				"project": r.Project, "source": r.Source, "position": r.Position, "updated_at": timeText(r.UpdatedAt),
			}
		},
	}
}

// serviceLevelFilter selects the rows of the service level, which have no
// project, for true, and the rows of projects for false.
func serviceLevelFilter() filter {
	return filter{
		Filter: querykind.Filter{
			Name: "service_level", Type: querykind.FieldBoolean, Description: "whether the row belongs to the service level",
		},
		where: func(q *gorm.DB, value any) (*gorm.DB, error) {
			b, ok := value.(bool)
			if !ok {
				return nil, invalidValue("service_level")
			}
			if b {
				return q.Where("project_id = ''"), nil
			}
			return q.Where("project_id <> ''"), nil
		},
	}
}

// projectLabel names project in a title, the empty project as the service
// level.
func projectLabel(project string) string {
	if project == "" {
		return "the service level"
	}
	return project
}
