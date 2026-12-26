//
// Tencent is pleased to support the open source community by making trpc-agent-go available.
//
// Copyright (C) 2025 Tencent.  All rights reserved.
//
// trpc-agent-go is licensed under the Apache License Version 2.0.
//
//

package runner

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	aguievents "github.com/ag-ui-protocol/ag-ui/sdks/community/go/pkg/core/events"
	"github.com/stretchr/testify/require"
	"trpc.group/trpc-go/trpc-agent-go/server/agui/adapter"
	"trpc.group/trpc-go/trpc-agent-go/server/agui/internal/track"
	"trpc.group/trpc-go/trpc-agent-go/session"
	"trpc.group/trpc-go/trpc-agent-go/session/inmemory"
)

// followTimestamp is shared by every event of these tests, so a follow cursor
// can only tell events apart by the position the storage reported.
var followTimestamp = time.Date(2026, 12, 26, 12, 0, 0, 600, time.UTC)

func TestMessagesSnapshotFollow_SameTimestampAfterCursorPosition_EmitsEvent(t *testing.T) {
	events := positionedTrackEvents([]session.TrackEvent{
		newUserMessageTrackEventAt(t, "user-1", "hi", followTimestamp),
		newTrackEventAt(t, aguievents.NewTextMessageStartEvent("msg-1", aguievents.WithRole("assistant")), followTimestamp),
		newTrackEventAt(t, aguievents.NewTextMessageContentEvent("msg-1", "hello"), followTimestamp),
		newTrackEventAt(t, aguievents.NewRunFinishedEvent("thread", "real-run"), followTimestamp),
	})
	r := newFollowTestRunner(&sequenceTracker{
		first:  &session.TrackEvents{Track: track.TrackAGUI, Events: events[:2]},
		second: &session.TrackEvents{Track: track.TrackAGUI, Events: events[2:]},
	})

	stream, err := r.MessagesSnapshot(context.Background(), &adapter.RunAgentInput{ThreadID: "thread", RunID: "req-run"})
	require.NoError(t, err)

	collected := collectAGUIEvents(t, stream)
	require.Len(t, collected, 4)
	require.IsType(t, (*aguievents.RunStartedEvent)(nil), collected[0])
	require.IsType(t, (*aguievents.MessagesSnapshotEvent)(nil), collected[1])
	require.Equal(t, "hello", contentDelta(t, collected[2]))
	finished, ok := collected[3].(*aguievents.RunFinishedEvent)
	require.True(t, ok)
	require.Equal(t, "req-run", finished.RunID())
}

func TestMessagesSnapshotFollow_PositionedInvalidTrackEvents_SkippedWithoutStalling(t *testing.T) {
	events := positionedTrackEvents([]session.TrackEvent{
		newUserMessageTrackEventAt(t, "user-1", "hi", followTimestamp),
		{Track: track.TrackAGUI, Payload: []byte("{"), Timestamp: followTimestamp},
		{Track: track.TrackAGUI, Payload: nil, Timestamp: followTimestamp},
		newTrackEventAt(t, aguievents.NewTextMessageContentEvent("msg-1", "hello"), followTimestamp),
	})
	r := newFollowTestRunner(&sequenceTracker{
		first:  &session.TrackEvents{Track: track.TrackAGUI, Events: events[:1]},
		second: &session.TrackEvents{Track: track.TrackAGUI, Events: events[1:]},
	})

	stream, err := r.MessagesSnapshot(context.Background(), &adapter.RunAgentInput{ThreadID: "thread", RunID: "req-run"})
	require.NoError(t, err)

	collected := collectAGUIEvents(t, stream)
	require.Len(t, collected, 4)
	require.IsType(t, (*aguievents.RunStartedEvent)(nil), collected[0])
	require.IsType(t, (*aguievents.MessagesSnapshotEvent)(nil), collected[1])
	require.Equal(t, "hello", contentDelta(t, collected[2]))
	errEvt, ok := collected[3].(*aguievents.RunErrorEvent)
	require.True(t, ok)
	require.Equal(t, "messages snapshot follow timeout", errEvt.Message)
}

// A storage that returns the cursor event or earlier ones again must not make
// the stream repeat them.
func TestMessagesSnapshotFollow_TrackEventsAtOrBeforeCursorPosition_EmittedOnce(t *testing.T) {
	events := positionedTrackEvents([]session.TrackEvent{
		newUserMessageTrackEventAt(t, "user-1", "hi", followTimestamp),
		newTrackEventAt(t, aguievents.NewTextMessageContentEvent("msg-1", "hello"), followTimestamp),
		newTrackEventAt(t, aguievents.NewTextMessageContentEvent("msg-1", "again"), followTimestamp),
	})
	r := newFollowTestRunner(&sequenceTracker{
		first:  &session.TrackEvents{Track: track.TrackAGUI, Events: events[:1]},
		second: &session.TrackEvents{Track: track.TrackAGUI, Events: events},
	})

	stream, err := r.MessagesSnapshot(context.Background(), &adapter.RunAgentInput{ThreadID: "thread", RunID: "req-run"})
	require.NoError(t, err)

	collected := collectAGUIEvents(t, stream)
	require.Len(t, collected, 5)
	require.IsType(t, (*aguievents.RunStartedEvent)(nil), collected[0])
	require.IsType(t, (*aguievents.MessagesSnapshotEvent)(nil), collected[1])
	require.Equal(t, "hello", contentDelta(t, collected[2]))
	require.Equal(t, "again", contentDelta(t, collected[3]))
	errEvt, ok := collected[4].(*aguievents.RunErrorEvent)
	require.True(t, ok)
	require.Equal(t, "messages snapshot follow timeout", errEvt.Message)
}

// Every event is written with the timestamp of the event the follow cursor
// points at. Only positions can deliver them, across ticks, once each.
func TestMessagesSnapshotFollow_InMemorySameTimestampEvents_EmittedOnceInWriteOrder(t *testing.T) {
	ctx := context.Background()
	svc := newPollNotifyingSessionService()
	defer svc.Close()
	key := session.Key{AppName: "demo", UserID: "user", SessionID: "thread"}
	sess, err := svc.CreateSession(ctx, key, session.StateMap{})
	require.NoError(t, err)
	appendTrackEvents(t, svc, sess, newUserMessageTrackEventAt(t, "user-1", "hi", followTimestamp))

	r := New(
		noopBaseRunner{},
		WithAppName("demo"),
		WithSessionService(svc),
		WithFlushInterval(time.Millisecond),
		WithMessagesSnapshotFollowEnabled(true),
		WithMessagesSnapshotFollowMaxDuration(5*time.Second),
	).(*runner)
	stream, err := r.MessagesSnapshot(ctx, &adapter.RunAgentInput{ThreadID: "thread", RunID: "req-run"})
	require.NoError(t, err)
	// The follow blocks on every event until it is read, so drain the stream
	// while the test waits for polls.
	emitted := make(chan aguievents.Event, 32)
	go func() {
		defer close(emitted)
		for evt := range stream {
			emitted <- evt
		}
	}()
	require.IsType(t, (*aguievents.RunStartedEvent)(nil), nextEmittedEvent(t, emitted))
	require.IsType(t, (*aguievents.MessagesSnapshotEvent)(nil), nextEmittedEvent(t, emitted))

	// Each write lands after the poll that consumed the previous batch, so the
	// batches are read by different ticks. The first batch also shares the
	// timestamp of the event the cursor started at.
	appendAfterFollowPoll(t, svc, sess, contentTrackEvents(t, 0, 3)...)
	appendAfterFollowPoll(t, svc, sess, contentTrackEvents(t, 3, 3)...)
	// An idle poll between the writes and the terminal event must emit nothing.
	waitForFollowPolls(t, svc, 2)
	appendTrackEvents(t, svc, sess, newTrackEventAt(t, aguievents.NewRunFinishedEvent("thread", "real-run"), followTimestamp))

	collected := collectEmittedEvents(emitted)
	require.Len(t, collected, 7)
	deltas := make([]string, 0, 6)
	for _, evt := range collected[:6] {
		deltas = append(deltas, contentDelta(t, evt))
	}
	require.Equal(t, []string{"chunk-0", "chunk-1", "chunk-2", "chunk-3", "chunk-4", "chunk-5"}, deltas)
	finished, ok := collected[6].(*aguievents.RunFinishedEvent)
	require.True(t, ok)
	require.Equal(t, "req-run", finished.RunID())
}

func newFollowTestRunner(tr track.Tracker) *runner {
	return &runner{
		runner:                            noopBaseRunner{},
		userIDResolver:                    NewOptions().UserIDResolver,
		runAgentInputHook:                 NewOptions().RunAgentInputHook,
		appName:                           "demo",
		tracker:                           tr,
		flushInterval:                     time.Millisecond,
		timeout:                           time.Second,
		messagesSnapshotFollowEnabled:     true,
		messagesSnapshotFollowMaxDuration: 40 * time.Millisecond,
	}
}

// positionedTrackEvents stamps a storage position on each event, in order.
func positionedTrackEvents(events []session.TrackEvent) []session.TrackEvent {
	for i := range events {
		events[i].Cursor = session.TrackEventCursor{Timestamp: events[i].Timestamp, Seq: int64(i + 1)}
	}
	return events
}

// contentTrackEvents returns count content events numbered from start.
func contentTrackEvents(t *testing.T, start, count int) []session.TrackEvent {
	t.Helper()
	events := make([]session.TrackEvent, 0, count)
	for i := 0; i < count; i++ {
		events = append(events, newTrackEventAt(t,
			aguievents.NewTextMessageContentEvent("msg-1", fmt.Sprintf("chunk-%d", start+i)), followTimestamp))
	}
	return events
}

// appendAfterFollowPoll writes events, then waits until the polls that read
// and delivered them have run.
func appendAfterFollowPoll(t *testing.T, svc *pollNotifyingSessionService, sess *session.Session, events ...session.TrackEvent) {
	t.Helper()
	drainFollowPolls(svc)
	appendTrackEvents(t, svc, sess, events...)
	waitForFollowPolls(t, svc, 2)
}

func appendTrackEvents(t *testing.T, svc *pollNotifyingSessionService, sess *session.Session, events ...session.TrackEvent) {
	t.Helper()
	for i := range events {
		require.NoError(t, svc.AppendTrackEvent(context.Background(), sess, &events[i]))
	}
}

func waitForFollowPolls(t *testing.T, svc *pollNotifyingSessionService, count int) {
	t.Helper()
	for i := 0; i < count; i++ {
		select {
		case <-svc.polls:
		case <-time.After(5 * time.Second):
			require.FailNow(t, "timeout waiting for a follow poll")
		}
	}
}

func drainFollowPolls(svc *pollNotifyingSessionService) {
	for {
		select {
		case <-svc.polls:
		default:
			return
		}
	}
}

func nextEmittedEvent(t *testing.T, emitted <-chan aguievents.Event) aguievents.Event {
	t.Helper()
	select {
	case evt, ok := <-emitted:
		require.True(t, ok, "follow stream closed early")
		return evt
	case <-time.After(5 * time.Second):
		require.FailNow(t, "timeout waiting for a follow event")
		return nil
	}
}

func collectEmittedEvents(emitted <-chan aguievents.Event) []aguievents.Event {
	var events []aguievents.Event
	for evt := range emitted {
		events = append(events, evt)
	}
	return events
}

func contentDelta(t *testing.T, evt aguievents.Event) string {
	t.Helper()
	content, ok := evt.(*aguievents.TextMessageContentEvent)
	require.True(t, ok, "unexpected event %T", evt)
	return content.Delta
}

// pollNotifyingSessionService signals every track read after the initial
// snapshot, which is the first read of a follow stream.
type pollNotifyingSessionService struct {
	*inmemory.SessionService
	mu    sync.Mutex
	reads int
	polls chan struct{}
}

func newPollNotifyingSessionService() *pollNotifyingSessionService {
	return &pollNotifyingSessionService{
		SessionService: inmemory.NewSessionService(),
		polls:          make(chan struct{}, 16),
	}
}

func (s *pollNotifyingSessionService) GetTrackEvents(
	ctx context.Context,
	key session.Key,
	trackName session.Track,
	opts ...session.Option,
) (*session.TrackEvents, error) {
	s.mu.Lock()
	s.reads++
	polled := s.reads > 1
	s.mu.Unlock()
	if polled {
		select {
		case s.polls <- struct{}{}:
		default:
		}
	}
	return s.SessionService.GetTrackEvents(ctx, key, trackName, opts...)
}
