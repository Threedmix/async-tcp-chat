package chatpb

import (
	"encoding/binary"
	"errors"

	"github.com/panjf2000/gnet/v2"
	"google.golang.org/protobuf/proto"
)

const MaxMessageSize = 1024 * 1024

func EncodeMessage(msg *ChatMessage) ([]byte, error) {
	data, err := proto.Marshal(msg)
	if err != nil {
		return nil, err
	}

	if len(data) > MaxMessageSize {
		return nil, errors.New("message too large")
	}

	frame := binary.AppendUvarint(nil, uint64(len(data)))
	frame = append(frame, data...)

	return frame, nil
}

func DecodeMessage(c gnet.Conn) (*ChatMessage, error) {
	available := c.InboundBuffered()

	if available == 0 {
		return nil, nil
	}

	headerSize := available

	if headerSize > binary.MaxVarintLen64 {
		headerSize = binary.MaxVarintLen64
	}

	header, err := c.Peek(headerSize)
	if err != nil {
		return nil, err
	}

	size, n := binary.Uvarint(header)

	if n < 0 || (n == 0 && headerSize == binary.MaxVarintLen64) {
		return nil, errors.New("invalid varint")
	}

	if n == 0 {
		return nil, nil
	}

	if size == 0 || size > MaxMessageSize {
		return nil, errors.New("invalid message size")
	}

	totalSize := n + int(size)

	if available < totalSize {
		return nil, nil
	}

	frame, err := c.Next(totalSize)
	if err != nil {
		return nil, err
	}

	msg := &ChatMessage{}

	if err := proto.Unmarshal(frame[n:], msg); err != nil {
		return nil, err
	}

	return msg, nil
}
