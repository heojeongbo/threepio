package driver

import "encoding/json"

// Codec turns messages into bytes and back, for a transport that carries bytes
// and leaves their meaning to its user.
//
// A message can have code of its own for either, such as an UnmarshalJSON. Messages are
// decoded where they arrive, so that code returns quickly and does not use the transport:
// on one that receives everything on one goroutine, it would wait for an answer that
// cannot arrive before it has returned. What else it takes to make sense of a message is
// for whoever reads it to ask for.
type Codec interface {
	// Marshal encodes v, a pointer to a message. The bytes are the caller's.
	Marshal(v any) ([]byte, error)

	// Unmarshal decodes data into v, a pointer. What it leaves in v refers to
	// none of data.
	Unmarshal(data []byte, v any) error
}

// JSON is the [Codec] of encoding/json.
var JSON Codec = jsonCodec{}

type jsonCodec struct{}

func (jsonCodec) Marshal(v any) ([]byte, error)      { return json.Marshal(v) }
func (jsonCodec) Unmarshal(data []byte, v any) error { return json.Unmarshal(data, v) }

// Encoded is a [Message] that is still the bytes it arrived as.
type Encoded struct {
	// Topic is what Name returns.
	Topic string
	// Data is what Decode reads.
	Data []byte
	// Codec is what Decode reads it with.
	Codec Codec
}

var _ Message = Encoded{}

// Name implements [Message].
func (m Encoded) Name() string { return m.Topic }

// Decode implements [Message].
func (m Encoded) Decode(v any) error { return m.Codec.Unmarshal(m.Data, v) }
