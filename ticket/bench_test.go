package ticket

import (
	"fmt"
	"testing"
)

// BenchmarkSnapshot matters because a node does nothing else meanwhile.
func BenchmarkSnapshot(b *testing.B) {
	o := New()
	o.Apply(Command{Op: OpCreateEvent, Buyer: "admin", Num: 1, New: &EventSpec{Name: "field", Areas: []AreaSpec{{"grass", 1_000_000}}}})
	for i := range 100_000 {
		o.Apply(Command{Op: OpHold, Buyer: fmt.Sprint("buyer ", i), Num: 1, Event: "field", Area: "grass", Qty: 1, TTL: 1000})
	}
	snap := o.Snapshot()
	b.Run("save", func(b *testing.B) {
		b.SetBytes(int64(len(snap)))
		for b.Loop() {
			o.Snapshot()
		}
	})
	b.Run("load", func(b *testing.B) {
		b.SetBytes(int64(len(snap)))
		for b.Loop() {
			if err := New().Restore(snap); err != nil {
				b.Fatal(err)
			}
		}
	})
}
