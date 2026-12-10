package kafka

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

// QueryError is a search query parse error. Position counts characters from 1.
type QueryError struct {
	Position int
	Message  string
}

func (e *QueryError) Error() string { return fmt.Sprintf("position %d: %s", e.Position, e.Message) }

const maxQueryDepth = 32

const fieldsHint = "allowed: key, value, value.<path>, header, header.<name>, partition, offset, timestamp; " +
	"quote text that contains a colon"

// Filter is a parsed record search query.
type Filter struct{ root node }

// ParseFilter parses a query. An empty query yields nil: every record matches.
//
// Syntax: space-separated conditions (AND by default), OR, NOT or "-" before a
// condition, parentheses. A word or "quoted phrase" is searched
// case-insensitively in the key, value and header values. A field condition is
// field, operator, value: ":" contains, "=" equals, "!=" not equals, "~" regexp,
// ">" ">=" "<" "<=" comparison; "field:*" means the field is present.
func ParseFilter(query string) (*Filter, error) {
	tokens, err := lex([]rune(query))
	if err != nil {
		return nil, err
	}
	p := &parser{tokens: tokens}
	if p.peek().kind == tokenEnd {
		return nil, nil
	}
	root, err := p.or(0)
	if err != nil {
		return nil, err
	}
	if token := p.peek(); token.kind != tokenEnd {
		return nil, &QueryError{Position: token.pos, Message: "unexpected closing parenthesis"}
	}
	return &Filter{root: root}, nil
}

// Match checks a record; headers must already be redacted.
func (f *Filter) Match(record Record) bool {
	if f == nil {
		return true
	}
	return f.root.match(&matchContext{record: record})
}

type tokenKind int

const (
	tokenEnd tokenKind = iota
	tokenTerm
	tokenOpen
	tokenClose
	tokenAnd
	tokenOr
	tokenNot
)

type token struct {
	kind   tokenKind
	pos    int
	negate bool
	field  string
	op     string
	value  string
	quoted bool
}

var operators = []string{">=", "<=", "!=", ":", "=", "~", ">", "<"}

func lex(input []rune) ([]token, error) {
	var tokens []token
	for i := 0; i < len(input); {
		switch char := input[i]; {
		case unicode.IsSpace(char):
			i++
		case char == '(':
			tokens = append(tokens, token{kind: tokenOpen, pos: i + 1})
			i++
		case char == ')':
			tokens = append(tokens, token{kind: tokenClose, pos: i + 1})
			i++
		default:
			term, next, err := lexTerm(input, i)
			if err != nil {
				return nil, err
			}
			tokens = append(tokens, term)
			i = next
		}
	}
	return append(tokens, token{kind: tokenEnd, pos: len(input) + 1}), nil
}

func lexTerm(input []rune, start int) (token, int, error) {
	term := token{kind: tokenTerm, pos: start + 1}
	i := start
	if input[i] == '-' && i+1 < len(input) && !isBoundary(input[i+1]) {
		term.negate = true
		i++
	}
	var head, value strings.Builder
	current := &head
	quoted := false
	for i < len(input) && !isBoundary(input[i]) {
		char := input[i]
		if char == '"' {
			text, next, err := lexQuoted(input, i)
			if err != nil {
				return token{}, 0, err
			}
			current.WriteString(text)
			quoted = true
			i = next
			continue
		}
		if term.op == "" && !quoted && head.Len() > 0 {
			if op := operatorAt(input, i); op != "" {
				term.op = op
				current = &value
				i += len(op)
				continue
			}
		}
		current.WriteRune(char)
		i++
	}
	if term.op == "" {
		term.value, term.quoted = head.String(), quoted
		if !quoted && !term.negate {
			switch term.value {
			case "AND":
				term.kind = tokenAnd
			case "OR":
				term.kind = tokenOr
			case "NOT":
				term.kind = tokenNot
			}
		}
		return term, i, nil
	}
	term.field, term.value, term.quoted = head.String(), value.String(), quoted
	return term, i, nil
}

func lexQuoted(input []rune, start int) (string, int, error) {
	var text strings.Builder
	for i := start + 1; i < len(input); i++ {
		switch input[i] {
		case '"':
			return text.String(), i + 1, nil
		case '\\':
			if i+1 < len(input) && (input[i+1] == '"' || input[i+1] == '\\') {
				i++
			}
		}
		text.WriteRune(input[i])
	}
	return "", 0, &QueryError{Position: start + 1, Message: "unclosed quote"}
}

func isBoundary(char rune) bool { return unicode.IsSpace(char) || char == '(' || char == ')' }

func operatorAt(input []rune, i int) string {
	for _, op := range operators {
		if strings.HasPrefix(string(input[i:min(i+2, len(input))]), op) {
			return op
		}
	}
	return ""
}

type parser struct {
	tokens []token
	index  int
}

func (p *parser) peek() token { return p.tokens[p.index] }

func (p *parser) next() token {
	token := p.tokens[p.index]
	p.index++
	return token
}

func (p *parser) or(depth int) (node, error) {
	left, err := p.and(depth)
	if err != nil {
		return nil, err
	}
	for p.peek().kind == tokenOr {
		p.next()
		right, err := p.and(depth)
		if err != nil {
			return nil, err
		}
		left = orNode{left, right}
	}
	return left, nil
}

func (p *parser) and(depth int) (node, error) {
	left, err := p.unary(depth)
	if err != nil {
		return nil, err
	}
	for {
		switch p.peek().kind {
		case tokenAnd:
			p.next()
		case tokenTerm, tokenOpen, tokenNot:
		default:
			return left, nil
		}
		right, err := p.unary(depth)
		if err != nil {
			return nil, err
		}
		left = andNode{left, right}
	}
}

func (p *parser) unary(depth int) (node, error) {
	token := p.next()
	if depth > maxQueryDepth {
		return nil, &QueryError{Position: token.pos, Message: "nesting is too deep"}
	}
	switch token.kind {
	case tokenNot:
		inner, err := p.unary(depth + 1)
		if err != nil {
			return nil, err
		}
		return notNode{inner}, nil
	case tokenOpen:
		inner, err := p.or(depth + 1)
		if err != nil {
			return nil, err
		}
		if closing := p.next(); closing.kind != tokenClose {
			return nil, &QueryError{Position: closing.pos, Message: "expected closing parenthesis"}
		}
		return inner, nil
	case tokenTerm:
		term, err := compileTerm(token)
		if err != nil {
			return nil, err
		}
		if token.negate {
			return notNode{term}, nil
		}
		return term, nil
	default:
		return nil, &QueryError{Position: token.pos, Message: "expected a condition"}
	}
}

type node interface {
	match(ctx *matchContext) bool
}

type (
	andNode struct{ left, right node }
	orNode  struct{ left, right node }
	notNode struct{ inner node }
)

func (n andNode) match(ctx *matchContext) bool { return n.left.match(ctx) && n.right.match(ctx) }
func (n orNode) match(ctx *matchContext) bool  { return n.left.match(ctx) || n.right.match(ctx) }
func (n notNode) match(ctx *matchContext) bool { return !n.inner.match(ctx) }

// matchContext parses the value JSON at most once per record.
type matchContext struct {
	record Record
	parsed bool
	json   any
	isJSON bool
}

func (ctx *matchContext) valueJSON() (any, bool) {
	if !ctx.parsed {
		ctx.parsed = true
		decoder := json.NewDecoder(bytes.NewReader(ctx.record.Value))
		decoder.UseNumber()
		ctx.isJSON = decoder.Decode(&ctx.json) == nil && !decoder.More()
	}
	return ctx.json, ctx.isJSON
}

// textOf returns the bytes as text; invalid UTF-8 (binary data) is not searched.
func textOf(value []byte) (string, bool) {
	if value == nil || !utf8.Valid(value) {
		return "", false
	}
	return string(value), true
}

// headerText appends the decoded JWT payload to a token so email and other claims are searchable.
func headerText(value []byte) (string, bool) {
	text, ok := textOf(value)
	if !ok {
		return "", false
	}
	token := strings.TrimSpace(text)
	if len(token) > len("Bearer ") && strings.EqualFold(token[:len("Bearer ")], "Bearer ") {
		token = token[len("Bearer "):]
	}
	if parts := strings.Split(token, "."); len(parts) == 3 {
		if payload, err := base64.RawURLEncoding.DecodeString(parts[1]); err == nil && utf8.Valid(payload) {
			return text + "\n" + string(payload), true
		}
	}
	return text, true
}

// predicate checks one text value of a field.
type predicate func(text string) bool

func compileTerm(token token) (node, error) {
	if token.op == "" {
		needle := strings.ToLower(token.value)
		if needle == "" {
			return nil, &QueryError{Position: token.pos, Message: "empty search text"}
		}
		return anyTextNode{needle: needle}, nil
	}
	if token.value == "" && !token.quoted {
		return nil, &QueryError{Position: token.pos, Message: "expected a value after the operator"}
	}
	exists := token.op == ":" && token.value == "*" && !token.quoted
	field := strings.ToLower(token.field)
	switch {
	case field == "partition" || field == "offset":
		if exists {
			return constNode(true), nil
		}
		return compileNumber(token, field)
	case field == "timestamp" || field == "time":
		return compileTime(token)
	case field == "key" || field == "value":
		if exists {
			return existsNode{field: field}, nil
		}
		check, err := compilePredicate(token)
		if err != nil {
			return nil, err
		}
		return bytesNode{field: field, check: check}, nil
	case field == "header" || strings.HasPrefix(field, "header."):
		name := strings.TrimPrefix(token.field[len("header"):], ".")
		if field != "header" && name == "" {
			return nil, &QueryError{Position: token.pos, Message: "header name is missing"}
		}
		if exists {
			return headerNode{name: name}, nil
		}
		check, err := compilePredicate(token)
		if err != nil {
			return nil, err
		}
		return headerNode{name: name, check: check}, nil
	case strings.HasPrefix(field, "value."):
		path := strings.Split(token.field[len("value."):], ".")
		if slices.Contains(path, "") {
			return nil, &QueryError{Position: token.pos, Message: "empty JSON path segment"}
		}
		if exists {
			return jsonNode{path: path}, nil
		}
		check, err := compileJSONPredicate(token)
		if err != nil {
			return nil, err
		}
		return jsonNode{path: path, check: check}, nil
	default:
		return nil, &QueryError{Position: token.pos, Message: "unknown field; " + fieldsHint}
	}
}

func compilePredicate(token token) (predicate, error) {
	value := token.value
	switch token.op {
	case ":":
		needle := strings.ToLower(value)
		return func(text string) bool { return strings.Contains(strings.ToLower(text), needle) }, nil
	case "=":
		return func(text string) bool { return text == value }, nil
	case "!=":
		return func(text string) bool { return text != value }, nil
	case "~":
		pattern, err := regexp.Compile(value)
		if err != nil {
			return nil, &QueryError{Position: token.pos, Message: "invalid regular expression"}
		}
		return pattern.MatchString, nil
	default:
		return compareStrings(token.op, value), nil
	}
}

func compareStrings(op, value string) predicate {
	return func(text string) bool { return compare(op, strings.Compare(text, value)) }
}

func compare(op string, order int) bool {
	switch op {
	case ">":
		return order > 0
	case ">=":
		return order >= 0
	case "<":
		return order < 0
	case "<=":
		return order <= 0
	case "!=":
		return order != 0
	default:
		return order == 0
	}
}

func compileNumber(token token, field string) (node, error) {
	if token.op == "~" {
		return nil, &QueryError{Position: token.pos, Message: "partition and offset do not support regular expressions"}
	}
	number, err := strconv.ParseInt(token.value, 10, 64)
	if err != nil {
		return nil, &QueryError{Position: token.pos, Message: "expected an integer"}
	}
	return numberNode{field: field, op: token.op, value: number}, nil
}

func compileTime(token token) (node, error) {
	if token.op == "~" || token.op == ":" && token.value == "*" {
		return nil, &QueryError{Position: token.pos, Message: "timestamp supports = != > >= < <="}
	}
	moment, err := ParseTime(token.value)
	if err != nil {
		if moment, err = time.Parse(time.DateOnly, token.value); err != nil {
			return nil, &QueryError{Position: token.pos, Message: "expected RFC3339 time, YYYY-MM-DD date or unix ms"}
		}
	}
	return timeNode{op: token.op, value: moment}, nil
}

func compileJSONPredicate(token token) (predicate, error) {
	switch token.op {
	case ">", ">=", "<", "<=":
		if number, err := strconv.ParseFloat(token.value, 64); err == nil {
			return func(text string) bool {
				actual, err := strconv.ParseFloat(text, 64)
				return err == nil && compare(token.op, cmpFloat(actual, number))
			}, nil
		}
	}
	return compilePredicate(token)
}

func cmpFloat(a, b float64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

type constNode bool

func (n constNode) match(*matchContext) bool { return bool(n) }

type anyTextNode struct{ needle string }

func (n anyTextNode) match(ctx *matchContext) bool {
	contains := func(text string, ok bool) bool { return ok && strings.Contains(strings.ToLower(text), n.needle) }
	if contains(textOf(ctx.record.Key)) || contains(textOf(ctx.record.Value)) {
		return true
	}
	for _, header := range ctx.record.Headers {
		if contains(headerText(header.Value)) {
			return true
		}
	}
	return false
}

type existsNode struct{ field string }

func (n existsNode) match(ctx *matchContext) bool {
	if n.field == "key" {
		return ctx.record.Key != nil
	}
	return ctx.record.Value != nil
}

type bytesNode struct {
	field string
	check predicate
}

func (n bytesNode) match(ctx *matchContext) bool {
	value := ctx.record.Value
	if n.field == "key" {
		value = ctx.record.Key
	}
	text, ok := textOf(value)
	return ok && n.check(text)
}

// headerNode: empty name means any header; nil check means the header is present.
type headerNode struct {
	name  string
	check predicate
}

func (n headerNode) match(ctx *matchContext) bool {
	for _, header := range ctx.record.Headers {
		if n.name != "" && !strings.EqualFold(header.Key, n.name) {
			continue
		}
		if n.check == nil {
			return true
		}
		if text, ok := headerText(header.Value); ok && n.check(text) {
			return true
		}
	}
	return false
}

type numberNode struct {
	field string
	op    string
	value int64
}

func (n numberNode) match(ctx *matchContext) bool {
	actual := ctx.record.Offset
	if n.field == "partition" {
		actual = int64(ctx.record.Partition)
	}
	op := n.op
	if op == ":" {
		op = "="
	}
	return compare(op, cmpInt(actual, n.value))
}

func cmpInt(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

type timeNode struct {
	op    string
	value time.Time
}

func (n timeNode) match(ctx *matchContext) bool {
	op := n.op
	if op == ":" {
		op = "="
	}
	return compare(op, ctx.record.Timestamp.Compare(n.value))
}

// jsonNode: nil check means the path exists and is not null.
type jsonNode struct {
	path  []string
	check predicate
}

func (n jsonNode) match(ctx *matchContext) bool {
	current, ok := ctx.valueJSON()
	if !ok {
		return false
	}
	for _, segment := range n.path {
		switch container := current.(type) {
		case map[string]any:
			if current, ok = container[segment]; !ok {
				return false
			}
		case []any:
			index, err := strconv.Atoi(segment)
			if err != nil || index < 0 || index >= len(container) {
				return false
			}
			current = container[index]
		default:
			return false
		}
	}
	if current == nil {
		return false
	}
	if n.check == nil {
		return true
	}
	return n.check(jsonText(current))
}

func jsonText(value any) string {
	switch typed := value.(type) {
	case string:
		return typed
	case json.Number:
		return typed.String()
	default:
		encoded, _ := json.Marshal(typed)
		return string(encoded)
	}
}
