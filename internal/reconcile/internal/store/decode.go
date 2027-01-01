package store

import "github.com/wangzw/deepflow/internal/reconcile"

// WaitingUnitRows is the value of the kind column of reconcile_check_results
// rows that store a waiting unit.
const WaitingUnitRows = resultKindWaitingUnit

// Decode returns the record the row stores, as Records returns it. It returns
// an error when the affected column does not decode.
func (r AnomalyRecordRow) Decode() (reconcile.Record, error) { return r.record() }

// DecodeWaitingUnit returns the waiting unit the row stores, as WaitingUnits
// returns it. It returns an error for a row that is not of a waiting unit or
// whose payload does not decode.
func (r CheckResultRow) DecodeWaitingUnit() (reconcile.WaitingUnit, error) { return r.waitingUnit() }

// Decode returns the period the row stores, as Periods returns it; a stored
// text the code does not know reads as the zero value of its enumeration.
func (r ExcludedPeriodRow) Decode() reconcile.Period { return r.period() }
