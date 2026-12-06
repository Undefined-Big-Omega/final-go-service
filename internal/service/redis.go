package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"example.com/go-stream-analytics/internal/analytics"
	"github.com/redis/go-redis/v9"
)

var errNoAnalysis = errors.New("no processed events")

const prefix = "go-stream-analytics:"
const (
	historyKey    = prefix + "history"
	sequenceKey   = prefix + "sequence"
	sourceKey     = prefix + "latest-source"
	projectionKey = prefix + "latest-projection"
	publishedKey  = prefix + "published"
)

var appendEvent = redis.NewScript(`
local previous = redis.call('LRANGE', KEYS[1], 0, tonumber(ARGV[2]) - 1)
local version = redis.call('INCR', KEYS[2])
redis.call('LPUSH', KEYS[1], ARGV[1])
redis.call('LTRIM', KEYS[1], 0, tonumber(ARGV[2]) - 1)
return {version, previous}
`)

var publishResult = redis.NewScript(`
local latest = tonumber(redis.call('GET', KEYS[1]) or '0')
local version = tonumber(ARGV[1])
if latest >= version then
    return 0
end
redis.call('SET', KEYS[2], ARGV[2])
redis.call('SET', KEYS[1], ARGV[1])
redis.call('DEL', KEYS[3])
redis.pcall('SET', KEYS[3], ARGV[3], 'EX', 900)
return 1
`)

type redisStore struct {
	client *redis.Client
}

func (s redisStore) append(ctx context.Context, event analytics.Event) (analytics.Source, error) {
	eventJSON, err := json.Marshal(analytics.Baseline{CPU: event.CPU, RPS: event.RPS})
	if err != nil {
		return analytics.Source{}, err
	}
	reply, err := appendEvent.Run(ctx, s.client, []string{historyKey, sequenceKey},
		eventJSON, analytics.WindowSize).Slice()
	if err != nil {
		return analytics.Source{}, err
	}
	if len(reply) != 2 {
		return analytics.Source{}, fmt.Errorf("unexpected Redis window reply")
	}
	version, versionOK := reply[0].(int64)
	rawWindow, windowOK := reply[1].([]any)
	if !versionOK || !windowOK {
		return analytics.Source{}, fmt.Errorf("invalid Redis window fields")
	}
	source := analytics.Source{Version: version, Event: event, Previous: make([]analytics.Baseline, len(rawWindow))}
	for i, entry := range rawWindow {
		raw, ok := entry.(string)
		if !ok {
			return analytics.Source{}, fmt.Errorf("invalid entry in Redis window")
		}
		if err := json.Unmarshal([]byte(raw), &source.Previous[i]); err != nil {
			return analytics.Source{}, err
		}
	}
	return source, nil
}

func (s redisStore) publish(ctx context.Context, source analytics.Source, result []byte) error {
	raw, err := json.Marshal(source)
	if err != nil {
		return err
	}
	return publishResult.Run(ctx, s.client, []string{publishedKey, sourceKey, projectionKey},
		source.Version, raw, result).Err()
}

func (s redisStore) latest(ctx context.Context, useCache bool) ([]byte, string, error) {
	cacheStatus := "bypass"
	if useCache {
		raw, err := s.client.Get(ctx, projectionKey).Bytes()
		switch {
		case err == nil:
			return raw, "hit", nil
		case errors.Is(err, redis.Nil):
			cacheStatus = "miss"
		default:
			return nil, "error", err
		}
	}
	raw, err := s.client.Get(ctx, sourceKey).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, cacheStatus, errNoAnalysis
	}
	if err != nil {
		return nil, "error", err
	}
	var source analytics.Source
	if err := json.Unmarshal(raw, &source); err != nil {
		return nil, "error", err
	}
	result, err := json.Marshal(analytics.Analyze(source))
	return result, cacheStatus, err
}
