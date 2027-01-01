package flow

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"reflect"
	"slices"
	"strings"
	"time"
)

// param is one parameter of a parameters object: its dotted path, a function
// returning a pointer to its field, and whether a LimitSpec may be a multiple.
type param[S any] struct {
	path     string
	field    func(*S) any
	multiple bool
}

var policyParams = []param[Policy]{
	{path: "loops.review-returns", field: func(p *Policy) any { return &p.Loops.ReviewReturns }},
	{path: "loops.verification-failures", field: func(p *Policy) any { return &p.Loops.VerificationFailures }},
	{path: "loops.plan-round-trips", field: func(p *Policy) any { return &p.Loops.PlanRoundTrips }},
	{path: "loops.segment-rebuilds", field: func(p *Policy) any { return &p.Loops.SegmentRebuilds }},
	{path: "loops.train-judgements", field: func(p *Policy) any { return &p.Loops.TrainJudgements }},
	{path: "loops.engineer-stuck", field: func(p *Policy) any { return &p.Loops.EngineerStuck }},
	{path: "loops.engineer-questions", field: func(p *Policy) any { return &p.Loops.EngineerQuestions }},
	{path: "loops.scheduled-resumes", field: func(p *Policy) any { return &p.Loops.ScheduledResumes }},
	{path: "loops.architect-questions", field: func(p *Policy) any { return &p.Loops.ArchitectQuestions }},
	{path: "loops.follow-up-reports", field: func(p *Policy) any { return &p.Loops.FollowUpReports }},
	{path: "loops.submission-check-failures", field: func(p *Policy) any { return &p.Loops.SubmissionCheckFailures }},
	{path: "loops.empty-plan-resumes", field: func(p *Policy) any { return &p.Loops.EmptyPlanResumes }},
	{path: "loops.fault-round-trips", field: func(p *Policy) any { return &p.Loops.FaultRoundTrips }},
	{path: "loops.invalid-results", field: func(p *Policy) any { return &p.Loops.InvalidResults }},
	{path: "loops.action-retries", field: func(p *Policy) any { return &p.Loops.ActionRetries }},
	{path: "sizes.work-items-per-unit", field: func(p *Policy) any { return &p.Sizes.WorkItemsPerUnit }},
	{path: "sizes.dependency-depth", field: func(p *Policy) any { return &p.Sizes.DependencyDepth }},
	{path: "sizes.change-size", field: func(p *Policy) any { return &p.Sizes.ChangeSize }},
	{path: "engineers", field: func(p *Policy) any { return &p.Engineers }},
	{path: "project-sandbox-idle", field: func(p *Policy) any { return &p.ProjectSandboxIdle }},
	{path: "step-timeout", field: func(p *Policy) any { return &p.StepTimeout }},
	{path: "limits.silent-for", field: func(p *Policy) any { return &p.Limits.SilentFor }},
	{path: "limits.stop-grace", field: func(p *Policy) any { return &p.Limits.StopGrace }},
	{path: "limits.segment-build", field: func(p *Policy) any { return &p.Limits.SegmentBuild }, multiple: true},
	{path: "limits.segment-check", field: func(p *Policy) any { return &p.Limits.SegmentCheck }, multiple: true},
	{path: "limits.action-blocked", field: func(p *Policy) any { return &p.Limits.ActionBlocked }},
	{path: "limits.retrying", field: func(p *Policy) any { return &p.Limits.Retrying }},
	{path: "limits.mismatch", field: func(p *Policy) any { return &p.Limits.Mismatch }},
	{path: "limits.platform-unreadable", field: func(p *Policy) any { return &p.Limits.PlatformUnreadable }},
	{path: "observe-interval", field: func(p *Policy) any { return &p.ObserveInterval }},
	{path: "fetch-interval", field: func(p *Policy) any { return &p.FetchInterval }},
	{path: "dispatch-retry", field: func(p *Policy) any { return &p.DispatchRetry }},
	{path: "retention", field: func(p *Policy) any { return &p.Retention }},
	{path: "build-credentials", field: func(p *Policy) any { return &p.BuildCredentials }},
	{path: "image", field: func(p *Policy) any { return &p.Image }},
	{path: "package-cache", field: func(p *Policy) any { return &p.PackageCache }},
}

const trainMember = "train"

var trainParams = []param[TrainParams]{
	{path: "basic-check-command", field: func(t *TrainParams) any { return &t.BasicCheckCommand }},
	{path: "build-credentials", field: func(t *TrainParams) any { return &t.BuildCredentials }},
	{path: "max-segments", field: func(t *TrainParams) any { return &t.MaxSegments }},
	{path: "check-poll-interval", field: func(t *TrainParams) any { return &t.CheckPollInterval }},
	{path: "max-check-retries", field: func(t *TrainParams) any { return &t.MaxCheckRetries }},
	{path: "max-local-failures", field: func(t *TrainParams) any { return &t.MaxLocalFailures }},
	{path: "step-timeout", field: func(t *TrainParams) any { return &t.StepTimeout }},
	{path: "failure-deadline", field: func(t *TrainParams) any { return &t.FailureDeadline }},
}

// PolicyChange is a decoded parameters object of the set-policy control: the
// policy parameters it sets and, in Train, the train parameters it sets. The
// zero value changes nothing.
type PolicyChange struct {
	values Policy
	keys   []string
	// Train holds the train parameters the object sets, nil when it has no
	// train member. flow forwards them to train and does not store them.
	Train *TrainChange
}

// Keys returns the keys of the policy parameters c sets, as dotted paths
// such as "loops.review-returns", in a fixed order.
func (c PolicyChange) Keys() []string { return slices.Clone(c.keys) }

// MarshalJSON writes c as a parameters object that DecodePolicyParameters
// reads back to an equal change.
func (c PolicyChange) MarshalJSON() ([]byte, error) {
	obj := encodeParams(policyParams, c.keys, &c.values)
	if c.Train != nil {
		obj[trainMember] = encodeParams(trainParams, c.Train.keys, &c.Train.values)
	}
	return json.Marshal(obj)
}

// TrainChange holds the train parameters a parameters object sets.
type TrainChange struct {
	values TrainParams
	keys   []string
}

// Keys returns the keys of the train parameters c sets, such as
// "max-segments", in a fixed order.
func (c TrainChange) Keys() []string { return slices.Clone(c.keys) }

// With returns t with the parameters c sets replaced. It does not validate:
// train validates its parameters.
func (t TrainParams) With(c TrainChange) TrainParams {
	out := t
	out.BuildCredentials = slices.Clone(t.BuildCredentials)
	applyParams(trainParams, c.keys, &out, &c.values)
	return out
}

// With returns p with the parameters c sets replaced, after validating the
// result with Validate; on a validation error it returns the zero Policy and
// the error. c.Train is not applied.
func (p Policy) With(c PolicyChange) (Policy, error) {
	out := p
	out.BuildCredentials = slices.Clone(p.BuildCredentials)
	applyParams(policyParams, c.keys, &out, &c.values)
	if err := out.Validate(); err != nil {
		return Policy{}, err
	}
	return out, nil
}

// DecodePolicyParameters decodes the parameters object of the set-policy
// control: a JSON object whose keys are the kebab-case names of Policy's
// fields, the groups loops, sizes and limits being nested objects. Durations
// are Go duration text such as "90s"; a LimitSpec is {"fixed": <duration>} or
// {"multiple": <number>, "floor": <duration>}. The optional member "train" is
// an object with the kebab-case names of TrainParams' fields. Only the keys
// present change, inside groups too.
//
// An input that is not a JSON object, a key given twice in one object, a
// dotted key outside a group, an unknown key, or a value of the wrong type is
// ErrInvalidRequest naming the key. It checks only the form of each value;
// Policy.With validates the policy that results.
func DecodePolicyParameters(raw json.RawMessage) (PolicyChange, error) {
	obj, err := decodeObject("parameters", "", raw)
	if err != nil {
		return PolicyChange{}, err
	}
	var c PolicyChange
	if t, ok := obj[trainMember]; ok {
		delete(obj, trainMember)
		tobj, terr := decodeObject(trainMember, trainMember+".", t)
		if terr != nil {
			return PolicyChange{}, terr
		}
		c.Train = &TrainChange{}
		if c.Train.keys, err = decodeParams(trainParams, trainMember+".", tobj, &c.Train.values); err != nil {
			return PolicyChange{}, err
		}
	}
	if c.keys, err = decodeParams(policyParams, "", obj, &c.values); err != nil {
		return PolicyChange{}, err
	}
	return c, nil
}

// decodeObject decodes raw, a JSON object named path in error messages, into
// its members. A key given twice is refused as a duplicate parameter, named
// with keyPrefix, the path of the object's members in the whole object.
func decodeObject(path, keyPrefix string, raw json.RawMessage) (map[string]json.RawMessage, error) {
	notObject := invalid("%s: want a JSON object", path)
	dec := json.NewDecoder(bytes.NewReader(raw))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		return nil, notObject
	}
	obj := map[string]json.RawMessage{}
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return nil, notObject
		}
		key, _ := tok.(string)
		var value json.RawMessage
		if err := dec.Decode(&value); err != nil {
			return nil, notObject
		}
		if _, ok := obj[key]; ok {
			return nil, invalid("duplicate parameter %s%s", keyPrefix, key)
		}
		obj[key] = value
	}
	if _, err := dec.Token(); err != nil {
		return nil, notObject
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, notObject
	}
	return obj, nil
}

func findParam[S any](table []param[S], path string) (param[S], bool) {
	i := slices.IndexFunc(table, func(f param[S]) bool { return f.path == path })
	if i < 0 {
		return param[S]{}, false
	}
	return table[i], true
}

func isGroup[S any](table []param[S], key string) bool {
	return slices.ContainsFunc(table, func(f param[S]) bool { return strings.HasPrefix(f.path, key+".") })
}

// decodeParams decodes the members of obj into dst and returns the paths it
// set, in the table's order; prefix is the path of obj in the whole object.
func decodeParams[S any](table []param[S], prefix string, obj map[string]json.RawMessage, dst *S) ([]string, error) {
	present := map[string]json.RawMessage{}
	for _, k := range slices.Sorted(maps.Keys(obj)) {
		if _, ok := findParam(table, k); ok && !strings.Contains(k, ".") {
			present[k] = obj[k]
			continue
		}
		if !isGroup(table, k) {
			return nil, invalid("unknown parameter %s%s", prefix, k)
		}
		group, err := decodeObject(prefix+k, prefix+k+".", obj[k])
		if err != nil {
			return nil, err
		}
		for _, sk := range slices.Sorted(maps.Keys(group)) {
			path := k + "." + sk
			if _, ok := findParam(table, path); !ok {
				return nil, invalid("unknown parameter %s%s", prefix, path)
			}
			present[path] = group[sk]
		}
	}
	var keys []string
	for _, f := range table {
		raw, ok := present[f.path]
		if !ok {
			continue
		}
		if err := decodeValue(prefix+f.path, f.field(dst), raw); err != nil {
			return nil, err
		}
		keys = append(keys, f.path)
	}
	return keys, nil
}

func decodeValue(path string, ptr any, raw json.RawMessage) error {
	if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return invalid("parameter %s: null is not a value", path)
	}
	switch v := ptr.(type) {
	case *int:
		if json.Unmarshal(raw, v) != nil {
			return invalid("parameter %s: want an integer", path)
		}
	case *string:
		if json.Unmarshal(raw, v) != nil {
			return invalid("parameter %s: want a string", path)
		}
	case *[]string:
		var names []string
		if json.Unmarshal(raw, &names) != nil {
			return invalid("parameter %s: want an array of strings", path)
		}
		*v = names
	case *time.Duration:
		return decodeDuration(path, v, raw)
	case *LimitSpec:
		return decodeLimit(path, v, raw)
	}
	return nil
}

func decodeDuration(path string, d *time.Duration, raw json.RawMessage) error {
	var s string
	if json.Unmarshal(raw, &s) != nil {
		return invalid("parameter %s: want a duration text such as \"90s\"", path)
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return invalid("parameter %s: %q is not a duration text such as \"90s\"", path, s)
	}
	*d = v
	return nil
}

func decodeLimit(path string, spec *LimitSpec, raw json.RawMessage) error {
	obj, err := decodeObject("parameter "+path, path+".", raw)
	if err != nil {
		return err
	}
	var out LimitSpec
	for _, k := range slices.Sorted(maps.Keys(obj)) {
		sub := path + "." + k
		switch k {
		case "fixed":
			err = decodeDuration(sub, &out.Fixed, obj[k])
		case "floor":
			err = decodeDuration(sub, &out.Floor, obj[k])
		case "multiple":
			if json.Unmarshal(obj[k], &out.Multiple) != nil {
				err = invalid("parameter %s: want a number", sub)
			}
		default:
			err = invalid("unknown parameter %s", sub)
		}
		if err != nil {
			return err
		}
	}
	*spec = out
	return nil
}

func applyParams[S any](table []param[S], keys []string, dst, src *S) {
	for _, k := range keys {
		f, _ := findParam(table, k)
		d := f.field(dst)
		reflect.ValueOf(d).Elem().Set(reflect.ValueOf(f.field(src)).Elem())
		if names, ok := d.(*[]string); ok {
			*names = slices.Clone(*names)
		}
	}
}

func encodeParams[S any](table []param[S], keys []string, src *S) map[string]any {
	obj := map[string]any{}
	for _, k := range keys {
		f, _ := findParam(table, k)
		v := encodeValue(f.field(src))
		group, leaf, nested := strings.Cut(k, ".")
		if !nested {
			obj[k] = v
			continue
		}
		g, _ := obj[group].(map[string]any)
		if g == nil {
			g = map[string]any{}
			obj[group] = g
		}
		g[leaf] = v
	}
	return obj
}

func encodeValue(ptr any) any {
	switch v := ptr.(type) {
	case *int:
		return *v
	case *string:
		return *v
	case *[]string:
		if *v == nil {
			return []string{}
		}
		return *v
	case *time.Duration:
		return v.String()
	case *LimitSpec:
		spec := map[string]any{}
		if v.Fixed != 0 {
			spec["fixed"] = v.Fixed.String()
		}
		if v.Multiple != 0 {
			spec["multiple"] = v.Multiple
		}
		if v.Floor != 0 {
			spec["floor"] = v.Floor.String()
		}
		return spec
	}
	return nil
}
