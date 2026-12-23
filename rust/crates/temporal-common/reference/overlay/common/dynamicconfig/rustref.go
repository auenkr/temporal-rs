package dynamicconfig

import (
	"cmp"
	"reflect"
	"runtime"
	"slices"
)

// RustSetting describes a registered setting to the generator of the Rust port.
type RustSetting struct {
	Setting     GenericSetting
	Key         string
	Precedence  string
	Type        reflect.Type
	Default     reflect.Value // unless constrained
	Constrained []RustDefault
	Converter   string // Go function name
	Description string
}

type RustDefault struct {
	Constraints Constraints
	Value       reflect.Value
}

var rustPrecedences = map[Precedence]string{
	PrecedenceGlobal:        "Global",
	PrecedenceNamespace:     "Namespace",
	PrecedenceNamespaceID:   "NamespaceId",
	PrecedenceTaskQueue:     "TaskQueue",
	PrecedenceShardID:       "ShardId",
	PrecedenceTaskType:      "HistoryTaskType",
	PrecedenceDestination:   "Destination",
	PrecedenceChasmTaskType: "ChasmTaskType",
}

// RustSettings returns all registered settings sorted by key.
func RustSettings() []RustSetting {
	var out []RustSetting
	for _, s := range globalRegistry.settings {
		// Unexported fields can be read once the value is addressable.
		v := reflect.New(reflect.TypeOf(s)).Elem()
		v.Set(reflect.ValueOf(s))
		field := func(name string) reflect.Value {
			f := v.FieldByName(name)
			if !f.IsValid() {
				return f
			}
			return reflect.NewAt(f.Type(), f.Addr().UnsafePointer()).Elem()
		}
		convert := field("convert")
		r := RustSetting{
			Setting:     s,
			Key:         s.Key().String(),
			Precedence:  rustPrecedences[s.Precedence()],
			Type:        convert.Type().Out(0),
			Default:     field("def"),
			Converter:   runtime.FuncForPC(convert.Pointer()).Name(),
			Description: field("description").String(),
		}
		if r.Precedence == "" {
			panic("unknown precedence of " + r.Key)
		}
		if cdef := field("cdef"); cdef.IsValid() {
			for i := range cdef.Len() {
				d := cdef.Index(i)
				r.Constrained = append(r.Constrained, RustDefault{
					Constraints: d.FieldByName("Constraints").Interface().(Constraints),
					Value:       d.FieldByName("Value"),
				})
			}
		}
		out = append(out, r)
	}
	slices.SortFunc(out, func(a, b RustSetting) int { return cmp.Compare(a.Key, b.Key) })
	return out
}
