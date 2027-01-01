// Package startup settles the commands that the service left unfinished when it last stopped, one
// tenant at a time, before exec accepts calls.
//
// Queued records are ended lost first: they never started, and their callers do them again. The
// other unfinished records are then handled one by one in creation order: a running record, or a
// starting one with a backend command id, is tracked again; a starting one without is requested
// again with its key. Resent steps of one main clone therefore keep their order.
//
// A record that cannot be settled is logged with its ids and the class of the failure, never the
// failure's text, and is left for the next start; the other records go on. The package reaches the
// records and the commands only through its ports, Records and Commands.
package startup
