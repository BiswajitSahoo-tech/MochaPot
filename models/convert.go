package models

import (
	"fmt"
	"time"

	"github.com/sipun/mochapot/proto/logpb"
)

// LogToProto converts a models.Log to a protobuf LogEntry
func LogToProto(l *Log) *logpb.LogEntry {
	meta := make(map[string]string, len(l.Metadata))
	for k, v := range l.Metadata {
		meta[k] = fmt.Sprintf("%v", v)
	}

	return &logpb.LogEntry{
		TimestampUnixNs: l.Timestamp.UnixNano(),
		Level:           l.Level,
		Service:         l.Service,
		Message:         l.Message,
		Metadata:        meta,
		TraceId:         l.TraceID,
		Host:            l.Host,
		Type:            l.Type,
	}
}

// ProtoToLog converts a protobuf LogEntry to a models.Log
func ProtoToLog(pb *logpb.LogEntry) Log {
	meta := make(map[string]interface{}, len(pb.Metadata))
	for k, v := range pb.Metadata {
		meta[k] = v
	}

	return Log{
		Timestamp: time.Unix(0, pb.TimestampUnixNs),
		Level:     pb.Level,
		Service:   pb.Service,
		Message:   pb.Message,
		Metadata:  meta,
		TraceID:   pb.TraceId,
		Host:      pb.Host,
		Type:      pb.Type,
	}
}
