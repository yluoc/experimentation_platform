package proto_test

import (
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	abv1 "github.com/yluoc/experimentation_platform/proto/gen/go/abplatform/v1"
)

// TestExposureRoundTrip checks that the generated code compiles and that an
// ExposureEvent survives a marshal/unmarshal round trip unchanged.
func TestExposureRoundTrip(t *testing.T) {
	in := &abv1.ExposureEvent{
		EventId:       "e1",
		Ts:            timestamppb.New(timestamppb.Now().AsTime()),
		UnitId:        "u1",
		UnitType:      "user_id",
		ExperimentId:  7,
		LayerId:       3,
		Variant:       "treatment",
		ConfigVersion: 42,
	}
	b, err := proto.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	out := &abv1.ExposureEvent{}
	if err := proto.Unmarshal(b, out); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(in, out) {
		t.Fatalf("round trip mismatch: %v vs %v", in, out)
	}
}
