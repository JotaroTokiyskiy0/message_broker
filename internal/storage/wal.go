package storage

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"os"
	"sync"
	"time"
)

type RecordType uint8

const (
	RecordPublish RecordType = 0x01
	RecordAck     RecordType = 0x02
)

// walRecord — формат одной записи в журнале.
// Layout: [1 byte type][4 bytes payload length][payload JSON]
type walRecord struct {
	Type        RecordType        `json:"t"`
	MessageID   string            `json:"id"`
	Destination string            `json:"dst,omitempty"`
	Payload     []byte            `json:"p,omitempty"`
	Headers     map[string]string `json:"h,omitempty"`
	PublishedAt time.Time         `json:"at,omitempty"`
}

// RestoredMessage содержит данные, восстановленные из WAL при старте.
type RestoredMessage struct {
	MessageID   string
	Destination string
	Payload     []byte
	Headers     map[string]string
	PublishedAt time.Time
}

// WAL — append-only журнал с опережающей записью.
type WAL struct {
	mu   sync.Mutex
	file *os.File
}

func Open(path string) (*WAL, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	return &WAL{file: f}, nil
}

func (w *WAL) WritePublish(msgID, destination string, payload []byte, headers map[string]string, publishedAt time.Time) error {
	return w.write(walRecord{
		Type:        RecordPublish,
		MessageID:   msgID,
		Destination: destination,
		Payload:     payload,
		Headers:     headers,
		PublishedAt: publishedAt,
	})
}

func (w *WAL) WriteAck(msgID string) error {
	return w.write(walRecord{
		Type:      RecordAck,
		MessageID: msgID,
	})
}

func (w *WAL) write(rec walRecord) error {
	data, err := json.Marshal(rec)
	if err != nil {
		return err
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	var header [5]byte
	header[0] = byte(rec.Type)
	binary.LittleEndian.PutUint32(header[1:], uint32(len(data)))

	if _, err = w.file.Write(header[:]); err != nil {
		return err
	}
	_, err = w.file.Write(data)
	return err
}

// Recover читает WAL с начала и возвращает сообщения, для которых нет ACK.
// Вызывается один раз при старте брокера.
func (w *WAL) Recover() ([]RestoredMessage, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}

	published := make(map[string]RestoredMessage)
	acked := make(map[string]struct{})

	var header [5]byte
	for {
		if _, err := io.ReadFull(w.file, header[:]); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				break
			}
			return nil, err
		}

		recType := RecordType(header[0])
		length := binary.LittleEndian.Uint32(header[1:])

		data := make([]byte, length)
		if _, err := io.ReadFull(w.file, data); err != nil {
			break // усечённая запись в конце — пропускаем
		}

		var rec walRecord
		if err := json.Unmarshal(data, &rec); err != nil {
			continue
		}

		switch recType {
		case RecordPublish:
			published[rec.MessageID] = RestoredMessage{
				MessageID:   rec.MessageID,
				Destination: rec.Destination,
				Payload:     rec.Payload,
				Headers:     rec.Headers,
				PublishedAt: rec.PublishedAt,
			}
		case RecordAck:
			acked[rec.MessageID] = struct{}{}
		}
	}

	// Возвращаем только неподтверждённые
	result := make([]RestoredMessage, 0, len(published))
	for id, msg := range published {
		if _, ok := acked[id]; !ok {
			result = append(result, msg)
		}
	}
	return result, nil
}

func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.file.Close()
}
