package eventline

import (
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	"github.com/yluoc/experimentation_platform/sink/batch"
)

// Record encodes the event as the Kafka record the SDKs would produce.
func (e *Event) Record() (*kgo.Record, error) {
	v, err := proto.Marshal(e.Msg)
	if err != nil {
		return nil, err
	}
	return &kgo.Record{Topic: e.Topic, Key: []byte(e.Key), Value: v, Timestamp: e.Arrival}, nil
}

type partKey struct {
	topic string
	p     int32
}

type part struct {
	buf  batch.Buffer
	next int64
}

// ParquetWriter writes events straight into the sink's Parquet layout,
// through the sink's own batch package, with the partition franz-go would
// pick for the record key. It plays Kafka + sink: offsets start at
// FirstOffset in every partition.
type ParquetWriter struct {
	Opts        batch.Options
	Partitions  int
	MaxRows     int   // rows per partition per flush
	FirstOffset int64 // a second pass into the same tree needs a higher one

	parts        map[partKey]*part
	partitioners map[string]kgo.TopicPartitioner
	Events       map[string]int64
	Files        int
}

// NewParquetWriter returns a writer; call Add for every event, then Close.
func NewParquetWriter(o batch.Options, partitions, maxRows int, firstOffset int64) *ParquetWriter {
	return &ParquetWriter{Opts: o, Partitions: partitions, MaxRows: maxRows, FirstOffset: firstOffset,
		parts: map[partKey]*part{}, partitioners: map[string]kgo.TopicPartitioner{}, Events: map[string]int64{}}
}

func (w *ParquetWriter) flush(p *part) error {
	files, err := p.buf.Flush()
	w.Files += len(files)
	return err
}

// Add buffers one event, flushing its partition when it is full.
func (w *ParquetWriter) Add(e *Event) error {
	r, err := e.Record()
	if err != nil {
		return err
	}
	tpart := w.partitioners[e.Topic]
	if tpart == nil {
		// The partitioner franz-go uses when producing (murmur2 of the key),
		// so files land in the same partitions as in Kafka mode.
		tpart = kgo.StickyKeyPartitioner(nil).ForTopic(e.Topic)
		w.partitioners[e.Topic] = tpart
	}
	k := partKey{e.Topic, int32(tpart.Partition(r, w.Partitions))} //nolint:gosec // < partitions
	p := w.parts[k]
	if p == nil {
		buf, err := batch.NewBuffer(e.Topic, k.p, w.Opts)
		if err != nil {
			return err
		}
		p = &part{buf: buf, next: w.FirstOffset}
		w.parts[k] = p
	}
	if _, err := p.buf.Add(&batch.Record{Topic: e.Topic, Partition: k.p, Offset: p.next,
		Timestamp: e.Arrival, Key: r.Key, Value: r.Value}); err != nil {
		return err
	}
	p.next++
	w.Events[e.Topic]++
	if p.buf.Rows() >= w.MaxRows {
		return w.flush(p)
	}
	return nil
}

// Close flushes every partition.
func (w *ParquetWriter) Close() error {
	for _, p := range w.parts {
		if err := w.flush(p); err != nil {
			return err
		}
	}
	return nil
}
