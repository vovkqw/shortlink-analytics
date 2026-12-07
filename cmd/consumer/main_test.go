package main

import (
	"reflect"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/vovkqw/shortlink-analytics/internal/config"
)

func TestReaderConfig(t *testing.T) {
	cfg := config.Config{
		KafkaBrokers:       []string{"kafka-1:9092", "kafka-2:9092"},
		KafkaConsumerGroup: "shortlink-analytics-test",
		KafkaTopicClicks:   "link.clicks.test",
	}

	got := readerConfig(cfg)

	if want := []string{"kafka-1:9092", "kafka-2:9092"}; !reflect.DeepEqual(got.Brokers, want) {
		t.Fatalf("Brokers = %#v, want %#v", got.Brokers, want)
	}
	if got.GroupID != cfg.KafkaConsumerGroup {
		t.Fatalf("GroupID = %q, want %q", got.GroupID, cfg.KafkaConsumerGroup)
	}
	if got.Topic != cfg.KafkaTopicClicks {
		t.Fatalf("Topic = %q, want %q", got.Topic, cfg.KafkaTopicClicks)
	}
	if got.MinBytes != 1 {
		t.Fatalf("MinBytes = %d, want 1", got.MinBytes)
	}
	if got.MaxBytes != 10<<20 {
		t.Fatalf("MaxBytes = %d, want %d", got.MaxBytes, 10<<20)
	}
	if got.CommitInterval != 0 {
		t.Fatalf("CommitInterval = %v, want 0", got.CommitInterval)
	}
	if got.StartOffset != kafka.FirstOffset {
		t.Fatalf("StartOffset = %d, want kafka.FirstOffset (%d)", got.StartOffset, kafka.FirstOffset)
	}
}

func TestReaderConfigManualCommit(t *testing.T) {
	cfg := config.Config{
		KafkaBrokers:       []string{"kafka:9092"},
		KafkaConsumerGroup: "shortlink-analytics",
		KafkaTopicClicks:   "link.clicks",
	}

	got := readerConfig(cfg)

	if got.CommitInterval != 0 {
		t.Fatalf("CommitInterval = %v, want manual commits (0)", got.CommitInterval)
	}
	if got.CommitInterval == time.Second {
		t.Fatalf("CommitInterval = %v, want manual commits, not the kafka-go default", got.CommitInterval)
	}
}
