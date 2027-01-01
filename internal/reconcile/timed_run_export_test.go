package reconcile

// TimedJudgeRuns exposes timedJudgeRuns to the tests of package reconcile_test,
// which import reconciletest and so cannot live in this package.
var TimedJudgeRuns = timedJudgeRuns
