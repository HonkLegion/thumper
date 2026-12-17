package thumper

import (
	"reflect"
	"testing"

	thumperv1 "github.com/HonkLegion/thumper/proto/thumper/v1"
	amqp091 "github.com/rabbitmq/amqp091-go"
)

// An integer must reach the AMQP table as int64 (an AMQP long), because RabbitMQ
// ignores a double in x-opt-delivery-time and delivers the message without the delay.
func TestToTableKeepsValueTypes(t *testing.T) {
	intValue := func(i int64) *thumperv1.Value {
		return &thumperv1.Value{Kind: &thumperv1.Value_IntValue{IntValue: i}}
	}

	got := toTable(map[string]*thumperv1.Value{
		"x-opt-delivery-time": intValue(1797325429173),
		"float":               {Kind: &thumperv1.Value_FloatValue{FloatValue: 1}},
		"string":              {Kind: &thumperv1.Value_StringValue{StringValue: "7"}},
		"bool":                {Kind: &thumperv1.Value_BoolValue{BoolValue: true}},
		"bytes":               {Kind: &thumperv1.Value_BytesValue{BytesValue: []byte{0xff}}},
		"null":                {},
		"table": {Kind: &thumperv1.Value_TableValue{TableValue: &thumperv1.Table{
			Fields: map[string]*thumperv1.Value{"n": intValue(3)},
		}}},
		"list": {Kind: &thumperv1.Value_ListValue{ListValue: &thumperv1.ValueList{
			Items: []*thumperv1.Value{intValue(1), {Kind: &thumperv1.Value_FloatValue{FloatValue: 1.5}}},
		}}},
	})

	want := amqp091.Table{
		"x-opt-delivery-time": int64(1797325429173),
		"float":               float64(1),
		"string":              "7",
		"bool":                true,
		"bytes":               []byte{0xff},
		"null":                nil,
		"table":               amqp091.Table{"n": int64(3)},
		"list":                []any{int64(1), 1.5},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("table:\n got %#v\nwant %#v", got, want)
	}
	if err := got.Validate(); err != nil {
		t.Fatalf("not a valid AMQP table: %v", err)
	}
}

func TestToTableEmpty(t *testing.T) {
	if got := toTable(nil); got != nil {
		t.Fatalf("toTable(nil) = %#v, want nil", got)
	}
}

// fromValue panics on a kind it has no case for, so this fails when a kind is added to the proto file only.
func TestFromValueHandlesEveryKind(t *testing.T) {
	kinds := (&thumperv1.Value{}).ProtoReflect().Descriptor().Oneofs().ByName("kind").Fields()
	if kinds.Len() == 0 {
		t.Fatal("thumperv1.Value has no kinds")
	}
	for i := 0; i < kinds.Len(); i++ {
		kind := kinds.Get(i)
		t.Run(string(kind.Name()), func(t *testing.T) {
			v := &thumperv1.Value{}
			v.ProtoReflect().Set(kind, v.ProtoReflect().NewField(kind))
			if v.GetKind() == nil {
				t.Fatal("kind was not set")
			}
			fromValue(v)
		})
	}
}
