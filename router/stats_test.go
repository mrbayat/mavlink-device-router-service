package router

import "testing"

func TestFormatStatus(t *testing.T) {
	got := FormatStatus(Stats{Connections: 2, Sessions: 1, Drops: 3})
	want := "event=status service=router connections=2 sessions=1 drops=3\n"
	if got != want {
		t.Fatalf("got %q", got)
	}
}
