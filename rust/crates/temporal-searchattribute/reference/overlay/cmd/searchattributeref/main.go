// Program searchattributeref links the pinned Go server and writes what it does with search
// attributes as JSON lines. tests/go_compat.rs expects the same of the Rust crate.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/searchattribute"
	"go.temporal.io/server/common/searchattribute/sadefs"
)

type object = map[string]any

var output = json.NewEncoder(os.Stdout)

func check(err error) {
	if err != nil {
		panic(err)
	}
}

func emit(op string, input object, expected any) {
	check(output.Encode(object{"op": op, "input": input, "expected": expected}))
}

var types = []enumspb.IndexedValueType{
	enumspb.INDEXED_VALUE_TYPE_UNSPECIFIED,
	enumspb.INDEXED_VALUE_TYPE_TEXT,
	enumspb.INDEXED_VALUE_TYPE_KEYWORD,
	enumspb.INDEXED_VALUE_TYPE_INT,
	enumspb.INDEXED_VALUE_TYPE_DOUBLE,
	enumspb.INDEXED_VALUE_TYPE_BOOL,
	enumspb.INDEXED_VALUE_TYPE_DATETIME,
	enumspb.INDEXED_VALUE_TYPE_KEYWORD_LIST,
}

var scalars = []string{
	`null`, `true`, `false`, `True`, `0`, `-0`, `1`, `-1`, `01`, `+1`, `1.0`, `1.5`, `1.`, `.5`, `1e3`, `1E-7`,
	`100000`, `1000000`, `123456789`, `123456789.125`, `0.0001`, `0.00001`, `1e20`, `1e21`, `1e999`, `1e-999`,
	`9223372036854775807`, `9223372036854775808`, `-9223372036854775808`, `9007199254740993`,
	`""`, `"a"`, `"1"`, `"true"`, `"a<b>&c"`, `"\u003c\u00e9\ud83d\ude00"`, `"é😀\u2028"`, `"\ud800x"`, `"\/\b\f\n\r\t\\\""`,
	`"\x"`, `"\u12"`, `"unterminated`, "\"tab\t\"", "\"\x7f\"", "\"\xff\xc3\"", `"50% %s %d"`,
	`"2026-01-02T03:04:05Z"`, `"2026-01-02T03:04:05.123456789Z"`, `"2026-01-02T03:04:05.1234567891Z"`,
	`"2026-01-02T03:04:05.120+05:30"`, `"2026-01-02T03:04:05-00:00"`, `"2026-01-02T3:04:05Z"`,
	`"2026-01-02T03:04:05,5Z"`, `"2026-01-02T03:04:05z"`, `"2026-01-02t03:04:05Z"`, `"2026-01-02 03:04:05Z"`,
	`"2026-01-02T03:04:05"`, `"2026-01-02"`, `"2026-02-29T00:00:00Z"`, `"2024-02-29T00:00:00Z"`,
	`"2026-01-02T24:00:00Z"`, `"2026-01-02T23:59:60Z"`, `"0001-01-01T00:00:00Z"`, `"0000-01-01T00:00:00Z"`,
	`"9999-12-31T23:59:59.999999999Z"`, `"10000-01-01T00:00:00Z"`, `"2026-01-02T03:04:05+23:59"`,
	`"2026-01-02T03:04:05+01:60"`, `"2026-01-02T03:04:05+0100"`, `"2026-01-02T03:04:05\u005a"`,
	`{}`, `{"b":1,"a":[null,{"x":"y"}]}`, `{"a":1,"a":2}`, `{"a"}`, ``, ` `, ` 1 `, `1 2`, `nul`, `NaN`,
}

func jsonTexts() []string {
	texts := append([]string{
		`[]`, `[ ]`, `[[]]`, `[null]`, `[null,null]`, `[[null]]`, `[1,2]`, `[1,null]`, `[1,"a"]`, `["a","b"]`,
		`["a",null]`, `["a",1]`, `[["a"]]`, `[["a","b"]]`, `[["a"],["b"]]`, `[[["a"]]]`, `[true,false]`, `[1.5,2]`, `[1,2.5]`,
		`["2026-01-02T03:04:05Z","2026-01-02T03:04:05+01:00"]`, `[1,]`, `[,]`, `[`, `["a"`, ` [ "a" , "b" ] `, `[{}]`, `[1e999]`,
	}, scalars...)
	for _, scalar := range scalars {
		texts = append(texts, "["+scalar+"]")
	}
	return texts
}

func newPayload(encoding string, typeName string, data []byte) *commonpb.Payload {
	p := &commonpb.Payload{Metadata: map[string][]byte{}, Data: data}
	if encoding != "" {
		p.Metadata["encoding"] = []byte(encoding)
	}
	if typeName != "" {
		p.Metadata["type"] = []byte(typeName)
	}
	return p
}

// The input is a payload of these parts; []byte becomes base64.
func payloadInput(encoding string, typeName string, data []byte) object {
	return object{"encoding": encoding, "type_name": typeName, "data": data}
}

func with(input object, more object) object {
	maps.Copy(input, more)
	return input
}

func payloadOutput(p *commonpb.Payload) any {
	if p == nil {
		return nil
	}
	return payloadInput(string(p.Metadata["encoding"]), string(p.Metadata["type"]), p.Data)
}

// nil stands for a failure.
func decoded(value any, err error, t enumspb.IndexedValueType) any {
	if err != nil {
		return nil
	}
	encoded, err := sadefs.EncodeValue(value, t)
	check(err)
	return object{"go_type": fmt.Sprintf("%T", value), "payload": payloadOutput(encoded)}
}

func values() {
	decode := func(encoding string, typeName string, data []byte, ts ...enumspb.IndexedValueType) {
		p := newPayload(encoding, typeName, data)
		for _, t := range ts {
			for _, allowList := range []bool{false, true} {
				value, err := sadefs.DecodeValue(p, t, allowList)
				input := with(payloadInput(encoding, typeName, data), object{"type": t.String(), "allow_list": allowList})
				emit("decode", input, decoded(value, err, t))
			}
		}
		if len(ts) > 1 {
			list, err := sadefs.DecodeKeywordList(p)
			var expected any
			if err == nil {
				expected = object{"list": list, "nil": list == nil}
			}
			emit("decode_keyword_list", payloadInput(encoding, typeName, data), expected)
		}
	}
	for _, text := range jsonTexts() {
		decode("json/plain", "", []byte(text), types...)
	}
	for _, encoding := range []string{"", "binary/null", "binary/plain", "json/protobuf", "unknown"} {
		decode(encoding, "", nil, types...)
		decode(encoding, "", []byte("[1]"), types...)
	}
	for _, name := range []string{
		"Keyword", "KeywordList", "Int", "Datetime", "keyword", "Unspecified", "Unknown",
		"INDEXED_VALUE_TYPE_KEYWORD", "INDEXED_VALUE_TYPE_KEYWORD_LIST", "Keyword_List", "2", " Keyword",
	} {
		for _, text := range []string{`"a"`, `["a","b"]`, `1`} {
			decode("json/plain", name, []byte(text), enumspb.INDEXED_VALUE_TYPE_UNSPECIFIED)
			decode("json/plain", name, []byte(text), enumspb.INDEXED_VALUE_TYPE_KEYWORD)
		}
	}
}

func typeMap(t enumspb.IndexedValueType) *searchattribute.NameTypeMap {
	if t == enumspb.INDEXED_VALUE_TYPE_UNSPECIFIED {
		return nil
	}
	m := searchattribute.NewNameTypeMap(map[string]enumspb.IndexedValueType{"name": t})
	return &m
}

func texts() {
	for _, t := range types {
		for _, text := range jsonTexts() {
			attributes := &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{
				"name": newPayload("json/plain", "", []byte(text)),
			}}
			result, err := searchattribute.Stringify(attributes, typeMap(t))
			var expected any
			if s, ok := result["name"]; ok {
				expected = []byte(s)
			}
			emit("stringify", object{"data": []byte(text), "type": t.String()}, object{"text": expected, "failed": err != nil})
		}

		inputs := jsonTexts()
		for _, text := range scalars {
			var s string
			if json.Unmarshal([]byte(text), &s) == nil {
				inputs = append(inputs, s)
			}
		}
		inputs = append(inputs, "t", "T", "TRUE", "f", "0", "tRUE", "yes", "inf", "+Inf", "-infinity", "nan", "0x10", "+5", "-", "1e5", " 1", "[qwe]", "\u00a0[1]", "[1]x", "a[1]", "\t[\"a\"]\n")
		// Not compared: 1_000 and 0x1p-2, which Rust does not read as numbers.
		for _, text := range inputs {
			result, err := searchattribute.Parse(map[string]string{"name": text}, typeMap(t))
			expected := object{"payload": payloadOutput(result.GetIndexedFields()["name"]), "failed": err != nil}
			emit("parse", object{"text": []byte(text), "type": t.String()}, expected)
		}
	}
}

func typeNames(m map[string]enumspb.IndexedValueType) map[string]string {
	result := map[string]string{}
	for name, t := range m {
		result[name] = t.String()
	}
	return result
}

func names() {
	fields := sadefs.GetDBIndexSearchAttributes(nil).CustomSearchAttributes
	emit("maps", object{}, object{
		"system":             typeNames(sadefs.System()),
		"predefined":         typeNames(sadefs.Predefined()),
		"predefined_allowed": typeNames(sadefs.PredefinedWhiteList()),
		"reserved":           sadefs.Reserved(),
		"overridable":        sadefs.ChasmOverridableSystem(),
		"fields":             typeNames(fields),
		"few_fields": typeNames(sadefs.GetDBIndexSearchAttributes(map[enumspb.IndexedValueType]int{
			enumspb.INDEXED_VALUE_TYPE_KEYWORD: 12,
			enumspb.INDEXED_VALUE_TYPE_TEXT:    0,
		}).CustomSearchAttributes),
	})
	all := map[string]struct{}{}
	for _, m := range []map[string]enumspb.IndexedValueType{sadefs.System(), sadefs.Predefined(), fields} {
		for name := range m {
			all[name] = struct{}{}
			all["Temporal"+name] = struct{}{}
		}
	}
	maps.Copy(all, sadefs.Reserved())
	for _, name := range []string{
		"", "a", "é", "éé", "Custom", "temporalX", "Temporal", "ScheduleId", "ActivityId", "workflowid", "WorkflowID",
		"Keyword", "Keyword0", "Keyword00", "Keyword1", "Keyword99", "Keyword100", "Keyword001", "xKeyword01", "Keyword01x",
		"keyword01", "Keyword٠١", "Unspecified01", "Keyword01\n", "KeywordList99", "LowCardinalityKeyword01",
		"TemporalLowCardinalityKeyword01", "TemporalKeyword00", "TemporalKeyword99", "TemporalKeyword100",
		"TemporalUnspecified01", "TemporalKeyword01\n", "TemporalTemporalKeyword01",
	} {
		all[name] = struct{}{}
	}
	for name := range all {
		preallocated := []string{}
		for _, t := range types {
			if sadefs.IsPreallocatedCSAFieldName(name, t) {
				preallocated = append(preallocated, t.String())
			}
		}
		emit("name", object{"name": name}, object{
			"system":           sadefs.IsSystem(name),
			"reserved":         sadefs.IsReserved(name),
			"mappable":         sadefs.IsMappable(name),
			"chasm_system":     sadefs.IsChasmSystem(name),
			"overridable":      sadefs.IsChasmOverridableSystem(name),
			"chasm":            sadefs.IsChasmSearchAttribute(name),
			"column":           sadefs.GetSqlDbColName(name),
			"preallocated":     preallocated,
			"preallocated_any": sadefs.IsPreallocatedCSAFieldNameOfAnyType(name),
		})
	}
	for _, query := range []string{"", " ", "a = 1", " a = 1 or b = 2 "} {
		emit("query", object{"query": query}, sadefs.QueryWithAnyNamespaceDivision(query))
	}
}

type acceptAll struct {
	manager.VisibilityManager
}

func (acceptAll) GetIndexName() string { return "" }

func (acceptAll) ValidateCustomSearchAttributes(values map[string]any) (map[string]any, error) {
	return values, nil
}

func outcome(err error) any {
	if err == nil {
		return nil
	}
	var invalid *serviceerror.InvalidArgument
	return object{"message": []byte(err.Error()), "invalid_argument": errors.As(err, &invalid)}
}

func messages() {
	validator := func(allowList bool, suppress bool) *searchattribute.Validator {
		return searchattribute.NewValidator(
			searchattribute.NewTestProvider(),
			searchattribute.NewTestMapperProvider(&searchattribute.TestMapper{}),
			dynamicconfig.GetIntPropertyFnFilteredByNamespace(2),
			dynamicconfig.GetIntPropertyFnFilteredByNamespace(5),
			dynamicconfig.GetIntPropertyFnFilteredByNamespace(40),
			acceptAll{},
			dynamicconfig.GetBoolPropertyFnFilteredByNamespace(allowList),
			dynamicconfig.GetBoolPropertyFnFilteredByNamespace(suppress),
			metrics.NoopMetricsHandler,
			log.NewNoopLogger(),
		)
	}
	validate := func(namespace string, encoding string, data string, names ...string) {
		fields := map[string]*commonpb.Payload{}
		for _, name := range names {
			fields[name] = newPayload(encoding, "", []byte(data))
		}
		attributes := &commonpb.SearchAttributes{IndexedFields: fields}
		for _, flags := range [][2]bool{{false, false}, {true, false}, {false, true}} {
			v := validator(flags[0], flags[1])
			emit("validate", object{
				"namespace": namespace, "encoding": encoding, "data": []byte(data), "names": names,
				"allow_list": flags[0], "suppress": flags[1],
			}, object{
				"validate": outcome(v.Validate(attributes, namespace)),
				"size":     outcome(v.ValidateSize(attributes, namespace)),
			})
		}
	}
	fields := []string{"Bool01", "Int01", "Double01", "Datetime01", "Keyword01", "KeywordList01", "Text01", "BuildIds"}
	for _, text := range jsonTexts() {
		for _, field := range fields {
			validate("test-namespace", "json/plain", text, field)
		}
	}
	others := []string{"Unknown", "wrong_field", "pass-through", "WorkflowId", "NamespaceId", "Memo"}
	for name := range sadefs.Predefined() {
		others = append(others, name)
	}
	for _, namespace := range []string{"test-namespace", "error-namespace", "other"} {
		for _, name := range append(others, "Int01") {
			validate(namespace, "json/plain", `"a"`, name)
			validate(namespace, "json/plain", `"too long"`, name)
		}
	}
	for _, encoding := range []string{"", "binary/null", "binary/plain", "json/protobuf", "binary/protobuf", "unknown"} {
		validate("test-namespace", encoding, "", "Int01")
		validate("test-namespace", encoding, "12", "Int01")
	}
	validate("test-namespace", "json/plain", "1")
	validate("test-namespace", "json/plain", "1", "Int01", "Int02")
	validate("test-namespace", "json/plain", "1", "Int01", "Int02", "Int03")

	mappers := searchattribute.NewTestMapperProvider(&searchattribute.TestMapper{WithCustomScheduleID: true})
	for _, namespace := range []string{"test-namespace", "error-namespace", "other"} {
		for _, name := range append(others, "Field", "Keyword10", "ScheduleId", "AliasForField", "AliasWithHyphenFor-x", "wrong_alias") {
			attributes := &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{name: {}}}
			for op, convert := range map[string]func(
				searchattribute.MapperProvider, *commonpb.SearchAttributes, string,
			) (*commonpb.SearchAttributes, error){
				"alias": searchattribute.AliasFields, "unalias": searchattribute.UnaliasFields,
			} {
				result, err := convert(mappers, attributes, namespace)
				names := []string{}
				for name := range result.GetIndexedFields() {
					names = append(names, name)
				}
				emit(op, object{"namespace": namespace, "name": name}, object{"names": names, "error": outcome(err)})
			}
		}
	}
}

func main() {
	names()
	values()
	texts()
	messages()
}
