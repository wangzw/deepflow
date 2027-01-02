package dashboard

import (
	"errors"
	"fmt"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
)

// Deps holds what Assemble builds the dashboard from: the module's database
// handle, the clock, the zone of the days, the change sequences of the eight
// sources and one implementation per port. Every member but Location is
// required.
type Deps struct {
	// DB is the handle every read opens its read-only transaction on; it must
	// not be a transaction.
	DB    *gorm.DB
	Clock clock.Clock
	// Location is the zone of the days of the stream and of the demands, units
	// and usage blocks; nil means time.Local.
	Location *time.Location
	Waiters  Waiters

	Projects         ProjectsPort
	Conversations    Conversations
	Items            ItemLookup
	PendingQuestions PendingLookup
	Pendings         PendingsPort
	Sessions         SessionLabels
	Runs             RunSessions
	Actions          ActionOwners
	TrainOwners      TrainOwners
	DispatchStops    DispatchStopsPort
	Anomalies        AnomaliesPort
	RecentLedger     RecentLedgerPort
	RecentFlow       RecentFlowPort
	RecentAnomalies  RecentAnomaliesPort
	DemandsFlow      DemandsFlow
	UnitsFlow        UnitsFlow
	UnitsLedger      UnitsLedger
	UnitsReconcile   UnitsReconcile
	UnitsAgent       UnitsAgent
	TrainTrain       TrainTrain
	TrainFlow        TrainFlow
	UsageStats       UsageStats
	UsageFlow        UsageFlow
}

// validate returns one error naming every missing member, and DB when it is a
// transaction.
func (d Deps) validate() error {
	var errs []error
	for _, m := range []struct {
		name    string
		missing bool
	}{
		{"DB", d.DB == nil},
		{"Clock", d.Clock == nil},
		{"Waiters", d.Waiters == nil},
		{"Projects", d.Projects == nil},
		{"Conversations", d.Conversations == nil},
		{"Items", d.Items == nil},
		{"PendingQuestions", d.PendingQuestions == nil},
		{"Pendings", d.Pendings == nil},
		{"Sessions", d.Sessions == nil},
		{"Runs", d.Runs == nil},
		{"Actions", d.Actions == nil},
		{"TrainOwners", d.TrainOwners == nil},
		{"DispatchStops", d.DispatchStops == nil},
		{"Anomalies", d.Anomalies == nil},
		{"RecentLedger", d.RecentLedger == nil},
		{"RecentFlow", d.RecentFlow == nil},
		{"RecentAnomalies", d.RecentAnomalies == nil},
		{"DemandsFlow", d.DemandsFlow == nil},
		{"UnitsFlow", d.UnitsFlow == nil},
		{"UnitsLedger", d.UnitsLedger == nil},
		{"UnitsReconcile", d.UnitsReconcile == nil},
		{"UnitsAgent", d.UnitsAgent == nil},
		{"TrainTrain", d.TrainTrain == nil},
		{"TrainFlow", d.TrainFlow == nil},
		{"UsageStats", d.UsageStats == nil},
		{"UsageFlow", d.UsageFlow == nil},
	} {
		if m.missing {
			errs = append(errs, fmt.Errorf("dashboard: %s is required", m.name))
		}
	}
	if d.DB != nil {
		if _, ok := d.DB.Statement.ConnPool.(gorm.TxCommitter); ok {
			errs = append(errs, fmt.Errorf("dashboard: DB: %w", dbtx.ErrInTransaction))
		}
	}
	return errors.Join(errs...)
}

// Assembly is the dashboard built from its Deps: the routes of the event
// stream and of the conversations. It has no background work of its own; a
// shared reader of the stream ends with its last connection. Safe for
// concurrent use.
type Assembly struct {
	routes Routes
}

// Assemble builds every part of the dashboard over d and starts nothing: one
// Markdown renderer and one Labeler, the ten block readers, the conversation
// feeds and routes and the event stream. The readers and the conversations
// label through the one Items and the one Sessions of d, and the stream and
// the readers that count days use the one zone of d.Location. Its error names
// every missing member of d at once; a DB that is a transaction is an error
// too.
func Assemble(d Deps) (*Assembly, error) {
	if err := d.validate(); err != nil {
		return nil, err
	}
	loc := d.Location
	if loc == nil {
		loc = time.Local
	}
	md := newMarkdown()
	labeler, err := newLabeler(labelSources{
		Items: d.Items, Pendings: d.PendingQuestions, Sessions: d.Sessions, Runs: d.Runs,
		Actions: d.Actions, Train: d.TrainOwners, Projects: d.Projects,
	})
	if err != nil {
		return nil, err
	}
	var readers []BlockReader
	var errs []error
	add := func(r BlockReader, err error) {
		readers, errs = append(readers, r), append(errs, err)
	}
	add(newProjectsReader(d.DB, d.Projects))
	add(newDispatchStopReader(d.DB, d.DispatchStops))
	add(newPendingReader(d.DB, d.Pendings, labeler, md))
	add(newAnomaliesReader(d.DB, d.Anomalies, labeler))
	add(newDemandsReader(demandsOptions{DB: d.DB, Location: loc, Flow: d.DemandsFlow, Items: d.Items}))
	add(newUnitsReader(unitsOptions{
		DB: d.DB, Location: loc, Markdown: md, Flow: d.UnitsFlow, Ledger: d.UnitsLedger,
		Reconcile: d.UnitsReconcile, Agent: d.UnitsAgent, Items: d.Items, Sessions: d.Sessions,
	}))
	add(newTrainReader(trainOptions{
		DB: d.DB, Markdown: md, Train: d.TrainTrain, Flow: d.TrainFlow, Items: d.Items, Sessions: d.Sessions,
	}))
	add(newRecentReader(d.DB, RecentSources{Ledger: d.RecentLedger, Flow: d.RecentFlow, Anomalies: d.RecentAnomalies},
		labeler, md))
	add(newUsageReader(usageOptions{DB: d.DB, Location: loc, Stats: d.UsageStats, Flow: d.UsageFlow, Items: d.Items}))
	add(newConversationsReader(d.DB, d.Conversations))
	if err = errors.Join(errs...); err != nil {
		return nil, err
	}
	conv := conversationConfig{Conversations: d.Conversations, Labels: d.Sessions, Markdown: md}
	feeds, err := newConversationFeeds(conv)
	if err != nil {
		return nil, err
	}
	s, err := newStream(streamConfig{
		DB: d.DB, Readers: readers, Waiters: d.Waiters, Feeds: feeds, Clock: d.Clock, Location: loc,
		PageVersion: PageVersion(),
	})
	if err != nil {
		return nil, err
	}
	routes, err := conversationRoutes(conv)
	if err != nil {
		return nil, err
	}
	a := &Assembly{}
	if err = a.routes.Add(append(routes, s.route())...); err != nil {
		return nil, err
	}
	return a, nil
}

// Routes returns the route of the event stream and the four conversation
// routes, sorted by operation ID.
func (a *Assembly) Routes() []Route { return a.routes.All() }
