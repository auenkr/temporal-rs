package main

import (
	"fmt"
	"hash/fnv"
	"iter"
	"math"
	"math/rand/v2"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type mode int

const (
	// presence sets every field that tracks presence to its zero value, which must not be
	// confused with an unset field.
	presence mode = iota
	// full sets every field.
	full
	// sparse sets about half of the fields.
	sparse
)

const (
	// Bounds for one generated message. Children are filled breadth first, so that all fields
	// near the root are covered before the budget is spent.
	maxMessages = 200
	maxDepth    = 6
	sparseCases = 3
)

// generated yields reproducible messages of one type. The number of cases is large enough to reach
// every alternative of every top-level oneof.
func generated(t protoreflect.MessageType) iter.Seq2[string, proto.Message] {
	return func(yield func(string, proto.Message) bool) {
		if !yield("empty", t.New().Interface()) {
			return
		}
		variants := 1
		oneofs := t.Descriptor().Oneofs()
		for i := range oneofs.Len() {
			variants = max(variants, oneofs.Get(i).Fields().Len())
		}
		for _, c := range []struct {
			name  string
			mode  mode
			count int
		}{{"presence", presence, variants}, {"full", full, variants}, {"sparse", sparse, sparseCases}} {
			for i := range c.count {
				name := fmt.Sprintf("%s-%d", c.name, i)
				if !yield(name, fill(t, name, c.mode, i)) {
					return
				}
			}
		}
	}
}

type filler struct {
	rand  *rand.Rand
	mode  mode
	queue []queued
}

type queued struct {
	message protoreflect.Message
	depth   int
}

func fill(t protoreflect.MessageType, name string, mode mode, variant int) proto.Message {
	seed := fnv.New64a()
	_, _ = seed.Write([]byte(string(t.Descriptor().FullName()) + "@" + name))
	f := &filler{rand: rand.New(rand.NewPCG(seed.Sum64(), 0)), mode: mode}
	root := t.New()
	f.queue = []queued{{root, 0}}
	for i := 0; i < len(f.queue) && i < maxMessages; i++ {
		item := f.queue[i]
		if item.depth > maxDepth {
			continue
		}
		choice := variant
		if i > 0 {
			choice = f.rand.IntN(1 << 16)
		}
		f.fields(item.message, item.depth, choice)
	}
	return root.Interface()
}

func (f *filler) fields(m protoreflect.Message, depth, variant int) {
	d := m.Descriptor()
	for i := range d.Oneofs().Len() {
		if oneof := d.Oneofs().Get(i); !oneof.IsSynthetic() {
			f.field(m, oneof.Fields().Get(variant%oneof.Fields().Len()), depth)
		}
	}
	for i := range d.Fields().Len() {
		field := d.Fields().Get(i)
		if oneof := field.ContainingOneof(); oneof != nil && !oneof.IsSynthetic() {
			continue
		}
		if f.mode == sparse && f.rand.IntN(2) == 0 {
			continue
		}
		f.field(m, field, depth)
	}
}

func (f *filler) field(m protoreflect.Message, field protoreflect.FieldDescriptor, depth int) {
	switch {
	case f.mode == presence:
		if field.HasPresence() {
			m.Set(field, m.NewField(field))
		}
	case field.IsMap():
		entries := m.Mutable(field).Map()
		for range 1 + f.rand.IntN(3) {
			key := f.scalar(field.MapKey()).MapKey()
			if field.MapValue().Message() != nil {
				f.enqueue(entries.Mutable(key).Message(), depth)
			} else {
				entries.Set(key, f.scalar(field.MapValue()))
			}
		}
	case field.IsList():
		list := m.Mutable(field).List()
		for range 1 + f.rand.IntN(3) {
			if field.Message() != nil {
				f.enqueue(list.AppendMutable().Message(), depth)
			} else {
				list.Append(f.scalar(field))
			}
		}
	case field.Message() != nil:
		f.enqueue(m.Mutable(field).Message(), depth)
	default:
		m.Set(field, f.scalar(field))
	}
}

func (f *filler) enqueue(m protoreflect.Message, depth int) {
	f.queue = append(f.queue, queued{m, depth + 1})
}

func (f *filler) scalar(field protoreflect.FieldDescriptor) protoreflect.Value {
	r := f.rand
	switch field.Kind() {
	case protoreflect.BoolKind:
		return protoreflect.ValueOfBool(r.IntN(4) != 0)
	case protoreflect.EnumKind:
		values := field.Enum().Values()
		if r.IntN(8) == 0 {
			// A value from a newer version.
			return protoreflect.ValueOfEnum(9999)
		}
		return protoreflect.ValueOfEnum(values.Get(r.IntN(values.Len())).Number())
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		return protoreflect.ValueOfInt32(pick[int32](r, math.MinInt32, -1, 1, 300, math.MaxInt32))
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		return protoreflect.ValueOfUint32(pick[uint32](r, 1, 300, math.MaxUint32))
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		return protoreflect.ValueOfInt64(pick[int64](r, math.MinInt64, -1, 1, 300, math.MaxInt64))
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		return protoreflect.ValueOfUint64(pick[uint64](r, 1, 300, math.MaxUint64))
	case protoreflect.FloatKind:
		return protoreflect.ValueOfFloat32(pick[float32](r, -1.5, 0.1, math.MaxFloat32))
	case protoreflect.DoubleKind:
		return protoreflect.ValueOfFloat64(pick[float64](r, -1.5, 0.1, math.MaxFloat64, math.Inf(1)))
	case protoreflect.StringKind:
		return protoreflect.ValueOfString(pick(r, "a", "workflow-id", "h\u00e9llo \u4e16\u754c", "nul\x00", "") + fmt.Sprint(r.IntN(1000)))
	case protoreflect.BytesKind:
		data := make([]byte, 1+r.IntN(200))
		for i := range data {
			data[i] = byte(r.Uint32())
		}
		return protoreflect.ValueOfBytes(data)
	default:
		panic(fmt.Sprintf("unsupported kind %s of %s", field.Kind(), field.FullName()))
	}
}

func pick[T any](r *rand.Rand, values ...T) T {
	return values[r.IntN(len(values))]
}
