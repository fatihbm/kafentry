package kafka

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
)

const (
	APIKeyMetadata = 3
)

type RequestHeader struct {
	APIKey        int16
	APIVersion    int16
	CorrelationID int32
}

type BrokerMetadata struct {
	NodeID int32
	Host   string
	Port   int32
}

type PartitionMetadata struct {
	ErrorCode int16
	Index     int32
	LeaderID  int32
	Replicas  []int32
	ISR       []int32
}

type TopicMetadata struct {
	ErrorCode  int16
	Name       string
	Partitions []PartitionMetadata
}

type MetadataResponse struct {
	CorrelationID int32
	Brokers       []BrokerMetadata
	Topics        []TopicMetadata
	ControllerID  int32
}

func DecodeRequestHeader(payload []byte) (RequestHeader, error) {
	if len(payload) < 8 {
		return RequestHeader{}, fmt.Errorf("payload too short to decode header, got %d bytes", len(payload))
	}
	return RequestHeader{
		APIKey:        int16(binary.BigEndian.Uint16(payload[0:2])),
		APIVersion:    int16(binary.BigEndian.Uint16(payload[2:4])),
		CorrelationID: int32(binary.BigEndian.Uint32(payload[4:8])),
	}, nil
}

func EncodeFrame(payload []byte) []byte {
	frame := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(frame[:4], uint32(len(payload)))
	copy(frame[4:], payload)
	return frame
}

func BuildMetadataRequest(correlationID int32) []byte {
	var body bytes.Buffer
	_ = binary.Write(&body, binary.BigEndian, int16(APIKeyMetadata))
	_ = binary.Write(&body, binary.BigEndian, int16(0))
	_ = binary.Write(&body, binary.BigEndian, correlationID)
	writeString(&body, "metadata-collector")
	_ = binary.Write(&body, binary.BigEndian, int32(0))
	return EncodeFrame(body.Bytes())
}

func ReadFrame(r io.Reader) ([]byte, error) {
	var size uint32
	if err := binary.Read(r, binary.BigEndian, &size); err != nil {
		return nil, err
	}

	payload := make([]byte, int(size))
	if _, err := io.ReadFull(r, payload); err != nil {
		return nil, err
	}

	return payload, nil
}

func ParseMetadataResponseV0(payload []byte) (MetadataResponse, error) {
	reader := bytes.NewReader(payload)

	var response MetadataResponse
	if err := binary.Read(reader, binary.BigEndian, &response.CorrelationID); err != nil {
		return response, err
	}

	brokers, err := readBrokerArray(reader)
	if err != nil {
		return response, err
	}
	topics, err := readTopicArray(reader)
	if err != nil {
		return response, err
	}

	response.Brokers = brokers
	response.Topics = topics
	response.ControllerID = -1
	return response, nil
}

func writeString(w io.Writer, value string) {
	_ = binary.Write(w, binary.BigEndian, int16(len(value)))
	_, _ = w.Write([]byte(value))
}

func readBrokerArray(r *bytes.Reader) ([]BrokerMetadata, error) {
	var length int32
	if err := binary.Read(r, binary.BigEndian, &length); err != nil {
		return nil, err
	}

	brokers := make([]BrokerMetadata, 0, length)
	for i := int32(0); i < length; i++ {
		var broker BrokerMetadata
		if err := binary.Read(r, binary.BigEndian, &broker.NodeID); err != nil {
			return nil, err
		}

		host, err := readString(r)
		if err != nil {
			return nil, err
		}
		broker.Host = host

		if err := binary.Read(r, binary.BigEndian, &broker.Port); err != nil {
			return nil, err
		}

		brokers = append(brokers, broker)
	}

	return brokers, nil
}

func readTopicArray(r *bytes.Reader) ([]TopicMetadata, error) {
	var length int32
	if err := binary.Read(r, binary.BigEndian, &length); err != nil {
		return nil, err
	}

	topics := make([]TopicMetadata, 0, length)
	for i := int32(0); i < length; i++ {
		var topic TopicMetadata
		if err := binary.Read(r, binary.BigEndian, &topic.ErrorCode); err != nil {
			return nil, err
		}
		name, err := readString(r)
		if err != nil {
			return nil, err
		}
		topic.Name = name

		partitions, err := readPartitionArray(r)
		if err != nil {
			return nil, err
		}
		topic.Partitions = partitions
		topics = append(topics, topic)
	}

	return topics, nil
}

func readPartitionArray(r *bytes.Reader) ([]PartitionMetadata, error) {
	var length int32
	if err := binary.Read(r, binary.BigEndian, &length); err != nil {
		return nil, err
	}

	partitions := make([]PartitionMetadata, 0, length)
	for i := int32(0); i < length; i++ {
		var partition PartitionMetadata
		if err := binary.Read(r, binary.BigEndian, &partition.ErrorCode); err != nil {
			return nil, err
		}
		if err := binary.Read(r, binary.BigEndian, &partition.Index); err != nil {
			return nil, err
		}
		if err := binary.Read(r, binary.BigEndian, &partition.LeaderID); err != nil {
			return nil, err
		}

		replicas, err := readInt32Array(r)
		if err != nil {
			return nil, err
		}
		isr, err := readInt32Array(r)
		if err != nil {
			return nil, err
		}

		partition.Replicas = replicas
		partition.ISR = isr
		partitions = append(partitions, partition)
	}

	return partitions, nil
}

func readInt32Array(r *bytes.Reader) ([]int32, error) {
	var length int32
	if err := binary.Read(r, binary.BigEndian, &length); err != nil {
		return nil, err
	}

	values := make([]int32, 0, length)
	for i := int32(0); i < length; i++ {
		var value int32
		if err := binary.Read(r, binary.BigEndian, &value); err != nil {
			return nil, err
		}
		values = append(values, value)
	}

	return values, nil
}

func readString(r *bytes.Reader) (string, error) {
	var length int16
	if err := binary.Read(r, binary.BigEndian, &length); err != nil {
		return "", err
	}
	if length < 0 {
		return "", nil
	}

	buf := make([]byte, int(length))
	if _, err := io.ReadFull(r, buf); err != nil {
		return "", err
	}
	return string(buf), nil
}

func CorrelationMismatch(expected, got int32) error {
	return fmt.Errorf("unexpected correlation id %d", got)
}
