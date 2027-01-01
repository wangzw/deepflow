package results

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

// node is a compiled JSON Schema. The evaluator supports the keywords below
// and reads past the annotations; compileSchema refuses any other keyword, so
// that no part of a schema is skipped without notice.
type node struct {
	never      bool
	types      []string
	properties map[string]*node
	required   []string
	additional *node
	items      *node
	enum       []any
	constant   []any
	minItems   *int
	minLength  *int
	pattern    *regexp.Regexp
	minimum    *float64
	maximum    *float64
	allOf      []*node
	anyOf      []*node
	oneOf      []*node
	not        *node
	ifNode     *node
	then       *node
	ref        *node
	// onlyRequired and onlyAnyOf say that the schema has no keyword but
	// required or anyOf; problems of oneOf and not name members then.
	onlyRequired bool
	onlyAnyOf    bool
}

var (
	annotations = []string{"$schema", "description", "title", "default"}
	jsonTypes   = []string{"null", "boolean", "object", "array", "number", "integer", "string"}
)

// compiler compiles one schema document. It expands a local $ref in place
// and refuses a $ref that reaches itself.
type compiler struct {
	defs      map[string]any
	expanding []string
}

// compileSchema compiles a schema document.
func compileSchema(data []byte) (*node, error) {
	raw, err := decodeJSON(data)
	if err != nil {
		return nil, fmt.Errorf("schema is not JSON: %w", err)
	}
	c := &compiler{}
	if obj, ok := raw.(map[string]any); ok && obj["$defs"] != nil {
		if c.defs, ok = obj["$defs"].(map[string]any); !ok {
			return nil, errors.New("schema: $defs is not an object")
		}
	}
	return c.compile(raw, "")
}

// decodeJSON decodes exactly one JSON value, keeping numbers as json.Number.
func decodeJSON(data []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, errTrailingData
	}
	return v, nil
}

var errTrailingData = errors.New("data follows the JSON value")

// compile compiles the schema v found at the schema location at.
func (c *compiler) compile(v any, at string) (*node, error) {
	var obj map[string]any
	switch s := v.(type) {
	case bool:
		return &node{never: !s}, nil
	case map[string]any:
		obj = s
	default:
		return nil, fmt.Errorf("schema%s: not an object or a boolean", at)
	}
	n := &node{}
	for _, k := range slices.Sorted(maps.Keys(obj)) {
		val, kat := obj[k], at+"/"+k
		var err error
		switch k {
		case "type":
			n.types, err = typeNames(val)
		case "properties":
			n.properties, err = c.compileMembers(val, kat)
		case "required":
			n.required, err = stringList(val)
		case "additionalProperties":
			n.additional, err = c.compile(val, kat)
		case "items":
			n.items, err = c.compile(val, kat)
		case "enum":
			n.enum, err = scalars(val)
		case "const":
			n.constant, err = scalars([]any{val})
		case "minItems":
			n.minItems, err = count(val)
		case "minLength":
			n.minLength, err = count(val)
		case "pattern":
			n.pattern, err = compilePattern(val)
		case "minimum":
			n.minimum, err = bound(val)
		case "maximum":
			n.maximum, err = bound(val)
		case "allOf":
			n.allOf, err = c.compileList(val, kat)
		case "anyOf":
			n.anyOf, err = c.compileList(val, kat)
		case "oneOf":
			n.oneOf, err = c.compileList(val, kat)
		case "not":
			n.not, err = c.compile(val, kat)
		case "if":
			n.ifNode, err = c.compile(val, kat)
		case "then":
			n.then, err = c.compile(val, kat)
		case "$ref":
			n.ref, err = c.resolve(val)
		case "$defs":
			if at != "" {
				err = errors.New("only the root may hold $defs")
			}
		default:
			if !slices.Contains(annotations, k) {
				err = errors.New("the keyword is not supported")
			}
		}
		if err != nil {
			return nil, fmt.Errorf("schema%s: %w", kat, err)
		}
	}
	n.onlyRequired = len(obj) == 1 && n.required != nil
	n.onlyAnyOf = len(obj) == 1 && n.anyOf != nil
	return n, nil
}

func (c *compiler) compileMembers(v any, at string) (map[string]*node, error) {
	obj, ok := v.(map[string]any)
	if !ok {
		return nil, errors.New("not an object")
	}
	members := make(map[string]*node, len(obj))
	for name, sub := range obj {
		n, err := c.compile(sub, at+"/"+name)
		if err != nil {
			return nil, err
		}
		members[name] = n
	}
	return members, nil
}

func (c *compiler) compileList(v any, at string) ([]*node, error) {
	list, ok := v.([]any)
	if !ok || len(list) == 0 {
		return nil, errors.New("not a non-empty array")
	}
	nodes := make([]*node, len(list))
	for i, sub := range list {
		n, err := c.compile(sub, at+"/"+strconv.Itoa(i))
		if err != nil {
			return nil, err
		}
		nodes[i] = n
	}
	return nodes, nil
}

// resolve compiles the target of a $ref, which must name an entry of the
// root's $defs.
func (c *compiler) resolve(v any) (*node, error) {
	ref, _ := v.(string)
	name, ok := strings.CutPrefix(ref, "#/$defs/")
	if !ok || strings.Contains(name, "/") {
		return nil, errors.New("only a reference #/$defs/<name> is supported")
	}
	name = strings.NewReplacer("~1", "/", "~0", "~").Replace(name)
	def, ok := c.defs[name]
	if !ok {
		return nil, fmt.Errorf("$defs has no entry %q", name)
	}
	if slices.Contains(c.expanding, name) {
		return nil, fmt.Errorf("the reference to %q is recursive", name)
	}
	c.expanding = append(c.expanding, name)
	defer func() { c.expanding = c.expanding[:len(c.expanding)-1] }()
	return c.compile(def, "/$defs/"+name)
}

func typeNames(v any) ([]string, error) {
	if s, ok := v.(string); ok {
		v = []any{s}
	}
	names, err := stringList(v)
	if err != nil {
		return nil, err
	}
	for _, t := range names {
		if !slices.Contains(jsonTypes, t) {
			return nil, fmt.Errorf("%q is not a JSON type", t)
		}
	}
	return names, nil
}

func stringList(v any) ([]string, error) {
	list, ok := v.([]any)
	if !ok {
		return nil, errors.New("not an array")
	}
	strs := make([]string, len(list))
	for i, e := range list {
		if strs[i], ok = e.(string); !ok {
			return nil, errors.New("not an array of strings")
		}
	}
	return strs, nil
}

// scalars accepts the values of enum and const: strings, booleans and null,
// which compare with ==.
func scalars(v any) ([]any, error) {
	list, ok := v.([]any)
	if !ok {
		return nil, errors.New("not an array")
	}
	for _, e := range list {
		switch e.(type) {
		case string, bool, nil:
		default:
			return nil, errors.New("only strings, booleans and null are supported as values")
		}
	}
	return list, nil
}

func count(v any) (*int, error) {
	n, ok := v.(json.Number)
	if !ok {
		return nil, errors.New("not a number")
	}
	i, err := strconv.Atoi(n.String())
	if err != nil || i < 0 {
		return nil, errors.New("not a non-negative integer")
	}
	return &i, nil
}

func bound(v any) (*float64, error) {
	n, ok := v.(json.Number)
	if !ok {
		return nil, errors.New("not a number")
	}
	f, err := n.Float64()
	if err != nil {
		return nil, err
	}
	return &f, nil
}

func compilePattern(v any) (*regexp.Regexp, error) {
	s, ok := v.(string)
	if !ok {
		return nil, errors.New("not a string")
	}
	return regexp.Compile(s)
}

// problem is one failure the evaluator found. keyword orders the problems
// found at one location.
type problem struct {
	path, keyword, message string
}

// evaluate appends to ps every problem of the value v, found at the JSON
// pointer ptr. A value of the wrong type gets that one problem and no other
// at its location.
func (n *node) evaluate(v any, ptr string, ps *[]problem) {
	add := func(keyword, message string) {
		*ps = append(*ps, problem{path: ptr, keyword: keyword, message: message})
	}
	if n.never {
		add("false", "no value is allowed here")
		return
	}
	if n.types != nil && !slices.ContainsFunc(n.types, func(t string) bool { return hasType(v, t) }) {
		add("type", fmt.Sprintf("expected %s, got %s", strings.Join(n.types, " or "), typeOf(v)))
		return
	}
	if n.enum != nil && !slices.Contains(n.enum, v) {
		add("enum", "must be one of "+quoteList(n.enum))
	}
	if n.constant != nil && v != n.constant[0] {
		add("const", "must be "+quoteList(n.constant))
	}
	switch x := v.(type) {
	case string:
		if n.minLength != nil && utf8.RuneCountInString(x) < *n.minLength {
			add("minLength", plural(*n.minLength, "must not be empty", "must be at least %d characters long"))
		}
		if n.pattern != nil && !n.pattern.MatchString(x) {
			add("pattern", "must match the pattern "+n.pattern.String())
		}
	case json.Number:
		// Bounds compare in float64, exact for integers within ±2^53.
		f, _ := strconv.ParseFloat(x.String(), 64)
		if n.minimum != nil && f < *n.minimum {
			add("minimum", "must be at least "+strconv.FormatFloat(*n.minimum, 'f', -1, 64))
		}
		if n.maximum != nil && f > *n.maximum {
			add("maximum", "must be at most "+strconv.FormatFloat(*n.maximum, 'f', -1, 64))
		}
	case []any:
		if n.minItems != nil && len(x) < *n.minItems {
			add("minItems", plural(*n.minItems, "must have at least one element", "must have at least %d elements"))
		}
		if n.items != nil {
			for i, e := range x {
				n.items.evaluate(e, pointer(ptr, strconv.Itoa(i)), ps)
			}
		}
	case map[string]any:
		n.evaluateObject(x, ptr, ps)
	}
	for _, sub := range n.allOf {
		sub.evaluate(v, ptr, ps)
	}
	if n.anyOf != nil && !slices.ContainsFunc(n.anyOf, func(sub *node) bool { return sub.holds(v) }) {
		add("anyOf", fmt.Sprintf("must match at least one of %d alternatives; matches none", len(n.anyOf)))
	}
	if n.oneOf != nil {
		if matched := countHolding(n.oneOf, v); matched != 1 {
			add("oneOf", oneOfMessage(n.oneOf, v, matched))
		}
	}
	if n.not != nil && n.not.holds(v) {
		add("not", notMessage(n.not, v))
	}
	if n.ifNode != nil && n.then != nil && n.ifNode.holds(v) {
		n.then.evaluate(v, ptr, ps)
	}
	if n.ref != nil {
		n.ref.evaluate(v, ptr, ps)
	}
}

func (n *node) evaluateObject(obj map[string]any, ptr string, ps *[]problem) {
	for _, name := range n.required {
		if _, ok := obj[name]; !ok {
			*ps = append(*ps, problem{pointer(ptr, name), "required", fmt.Sprintf("required field %q is missing", name)})
		}
	}
	for name, v := range obj {
		sub, declared := n.properties[name]
		switch {
		case declared:
			sub.evaluate(v, pointer(ptr, name), ps)
		case n.additional != nil && n.additional.never:
			*ps = append(*ps, problem{pointer(ptr, name), "additionalProperties", fmt.Sprintf("unknown field %q", name)})
		case n.additional != nil:
			n.additional.evaluate(v, pointer(ptr, name), ps)
		}
	}
}

// holds reports whether v meets n.
func (n *node) holds(v any) bool {
	var ps []problem
	n.evaluate(v, "", &ps)
	return len(ps) == 0
}

func countHolding(nodes []*node, v any) int {
	matched := 0
	for _, sub := range nodes {
		if sub.holds(v) {
			matched++
		}
	}
	return matched
}

// oneOfMessage names the members when every alternative requires a single
// member, as an "exactly one of" rule does.
func oneOfMessage(alternatives []*node, v any, matched int) string {
	var members []string
	for _, alt := range alternatives {
		if !alt.onlyRequired || len(alt.required) != 1 {
			return fmt.Sprintf("must match exactly one of %d alternatives; matches %d", len(alternatives), matched)
		}
		members = append(members, alt.required[0])
	}
	return fmt.Sprintf("exactly one of %s is present; %s", quoteList(members), presentMembers(members, v))
}

// notMessage names the members when n is an anyOf of required member sets,
// as an "at most one of" rule is.
func notMessage(n *node, v any) string {
	const generic = "matches a schema it must not match"
	if !n.onlyAnyOf {
		return generic
	}
	var members []string
	for _, alt := range n.anyOf {
		if !alt.onlyRequired {
			return generic
		}
		for _, m := range alt.required {
			if !slices.Contains(members, m) {
				members = append(members, m)
			}
		}
	}
	return fmt.Sprintf("at most one of %s is present; %s", quoteList(members), presentMembers(members, v))
}

func presentMembers(members []string, v any) string {
	obj, _ := v.(map[string]any)
	var present []string
	for _, m := range members {
		if _, ok := obj[m]; ok {
			present = append(present, strconv.Quote(m))
		}
	}
	switch len(present) {
	case 0:
		return "none is"
	case 1:
		return present[0] + " is"
	default:
		return strings.Join(present[:len(present)-1], ", ") + " and " + present[len(present)-1] + " are"
	}
}

func hasType(v any, t string) bool {
	switch x := v.(type) {
	case nil:
		return t == "null"
	case bool:
		return t == "boolean"
	case string:
		return t == "string"
	case []any:
		return t == "array"
	case map[string]any:
		return t == "object"
	case json.Number:
		return t == "number" || t == "integer" && isInteger(x.String())
	}
	return false
}

func typeOf(v any) string {
	for _, t := range jsonTypes {
		if t != "integer" && hasType(v, t) {
			return t
		}
	}
	return fmt.Sprintf("%T", v)
}

// isInteger reports whether the JSON number literal lit has an integer value.
// It reads the digits and the exponent instead of converting the number, so
// that it is exact and an exponent of any size costs nothing.
func isInteger(lit string) bool {
	mantissa, exp := lit, int64(0)
	if i := strings.IndexAny(lit, "eE"); i >= 0 {
		mantissa = lit[:i]
		// Out of range, ParseInt returns the bound with the right sign, which
		// decides the result just as well as the exact exponent.
		exp, _ = strconv.ParseInt(lit[i+1:], 10, 32)
	}
	whole, fraction, _ := strings.Cut(strings.TrimPrefix(mantissa, "-"), ".")
	digits := strings.TrimRight(whole+fraction, "0")
	if digits == "" {
		return true
	}
	trailingZeros := int64(len(whole) + len(fraction) - len(digits))
	return exp-int64(len(fraction))+trailingZeros >= 0
}

// quoteList writes JSON strings, booleans and null as JSON, separated by
// commas.
func quoteList[T any](values []T) string {
	quoted := make([]string, len(values))
	for i, v := range values {
		switch x := any(v).(type) {
		case string:
			quoted[i] = strconv.Quote(x)
		case nil:
			quoted[i] = "null"
		default:
			quoted[i] = fmt.Sprint(x)
		}
	}
	return strings.Join(quoted, ", ")
}

func plural(n int, one, many string) string {
	if n == 1 {
		return one
	}
	return fmt.Sprintf(many, n)
}

var pointerEscaper = strings.NewReplacer("~", "~0", "/", "~1")

// pointer appends a reference token to the JSON pointer ptr.
func pointer(ptr, token string) string {
	return ptr + "/" + pointerEscaper.Replace(token)
}
