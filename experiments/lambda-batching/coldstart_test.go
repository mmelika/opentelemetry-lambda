// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package batching_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/processor"
	"go.opentelemetry.io/collector/processor/batchprocessor"
	"go.opentelemetry.io/collector/processor/processortest"
	"go.opentelemetry.io/collector/processor/queuebatchprocessor"

	"github.com/open-telemetry/opentelemetry-lambda/collector/extension/awslambdaextension"
	"github.com/open-telemetry/opentelemetry-lambda/collector/processor/coldstartprocessor"
	"github.com/open-telemetry/opentelemetry-lambda/collector/processor/decoupleprocessor"
)

func oneSpan(name string, id byte) ptrace.Traces {
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	ss := rs.ScopeSpans().AppendEmpty()
	span := ss.Spans().AppendEmpty()
	span.SetName(name)
	span.SetSpanID(pcommon.SpanID{id})
	span.SetTraceID(pcommon.TraceID{42})
	switch name {
	case "cold":
		span.SetTraceID(pcommon.TraceID{7})
		span.Attributes().PutBool("faas.coldstart", true)
	case "invoke":
		span.Attributes().PutStr("faas.invocation.id", "invoke-1")
		span.SetParentSpanID(pcommon.SpanID{1})
		rs.Resource().Attributes().PutStr("service.name", "lambda-test")
		ss.Scope().SetName("invocation-scope")
	}
	return td
}

func checkPair(t *testing.T, sink *consumertest.TracesSink, total int) {
	t.Helper()
	require.Equal(t, total, sink.SpanCount())
	var cold, invoke int
	seen := make(map[pcommon.SpanID]bool)
	for _, td := range sink.AllTraces() {
		for _, rs := range td.ResourceSpans().All() {
			for _, ss := range rs.ScopeSpans().All() {
				for _, span := range ss.Spans().All() {
					require.False(t, seen[span.SpanID()], "duplicate span ID")
					seen[span.SpanID()] = true
					require.Equal(t, pcommon.TraceID{42}, span.TraceID())
					switch span.Name() {
					case "cold":
						cold++
						require.Equal(t, pcommon.SpanID{1}, span.ParentSpanID())
						service, ok := rs.Resource().Attributes().Get("service.name")
						require.True(t, ok)
						require.Equal(t, "lambda-test", service.Str())
						require.Equal(t, "invocation-scope", ss.Scope().Name())
					case "invoke":
						invoke++
						require.Equal(t, pcommon.SpanID{1}, span.ParentSpanID())
					}
				}
			}
		}
	}
	require.Equal(t, 1, cold)
	require.Equal(t, 1, invoke)
	for i := range total {
		require.True(t, seen[pcommon.SpanID{byte(i + 2)}])
	}
}

type traceCase struct {
	name                                          string
	upstream                                      processor.Factory
	inputs                                        int
	defaultBatch, omitDecouple, immediateShutdown bool
	wantCalls, wantAtFinish, wantAfterWait        int
}

// Feed one span per request, with a single worker and a healthy in-memory sink.
// Settle workers before finishing the invocation so this isolates batching from
// handoff scheduling. The notifier is global, so keep these tests serial.
func TestColdStartBoundary(t *testing.T) {
	q := queuebatchprocessor.NewFactory()
	for _, tc := range []traceCase{
		{name: "unbatched", inputs: 10, wantCalls: 10, wantAtFinish: 10, wantAfterWait: 10},
		{name: "legacy_ten", upstream: batchprocessor.NewFactory(), inputs: 10, wantCalls: 1, wantAtFinish: 10, wantAfterWait: 10},
		{name: "queue_min_ten", upstream: q, inputs: 10, wantCalls: 1, wantAtFinish: 10, wantAfterWait: 10},
		{name: "capacity_ten_only", upstream: q, inputs: 10, defaultBatch: true, wantCalls: 1},
		{name: "legacy_partial", upstream: batchprocessor.NewFactory(), inputs: 2, wantCalls: 1},
		{name: "partial", upstream: q, inputs: 2, wantCalls: 1},
		{name: "partial_without_decouple", upstream: q, inputs: 2, omitDecouple: true, wantCalls: 1, wantAfterWait: 2},
		{name: "partial_shutdown", upstream: q, inputs: 2, immediateShutdown: true, wantCalls: 1},
		{name: "partial_shutdown_without_decouple", upstream: q, inputs: 2, immediateShutdown: true, omitDecouple: true, wantCalls: 1},
	} {
		for _, order := range [][2]string{{"cold", "invoke"}, {"invoke", "cold"}} {
			t.Run(tc.name+"/"+order[0]+"_first", func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) { runTraceCase(t, tc, order) })
			})
		}
	}
}

func runTraceCase(t *testing.T, tc traceCase, order [2]string) {
	ctx, host := t.Context(), componenttest.NewNopHost()
	sink := new(consumertest.TracesSink)
	var downstream consumer.Traces = sink
	var d processor.Traces
	lifecycle := &notifier{}
	if !tc.omitDecouple {
		defer awslambdaextension.SetNotifier(awslambdaextension.GetNotifier())
		awslambdaextension.SetNotifier(lifecycle)
		f := decoupleprocessor.NewFactory()
		var err error
		d, err = f.CreateTraces(ctx, processortest.NewNopSettings(f.Type()), f.CreateDefaultConfig(), sink)
		require.NoError(t, err)
		require.NoError(t, d.Start(ctx, host))
		downstream = d
	}

	f := coldstartprocessor.NewFactory()
	cold, err := f.CreateTraces(ctx, processortest.NewNopSettings(f.Type()), f.CreateDefaultConfig(), downstream)
	require.NoError(t, err)
	require.NoError(t, cold.Start(ctx, host))
	calls := 0
	var entry consumer.Traces
	entry, err = consumer.NewTraces(func(ctx context.Context, td ptrace.Traces) error {
		calls++
		return cold.ConsumeTraces(ctx, td)
	}, consumer.WithCapabilities(cold.Capabilities()))
	require.NoError(t, err)

	var batch processor.Traces
	if u := tc.upstream; u != nil {
		cfg := u.CreateDefaultConfig()
		switch c := cfg.(type) {
		case *batchprocessor.Config:
			c.SendBatchSize = 10
		case *queuebatchprocessor.Config:
			require.EqualValues(t, 10, c.QueueSize)
			if !tc.defaultBatch {
				c.Batch.Get().MinSize = 10
			}
			require.NoError(t, c.Validate())
		}
		batch, err = u.CreateTraces(ctx, processortest.NewNopSettings(u.Type()), cfg, entry)
		require.NoError(t, err)
		require.NoError(t, batch.Start(ctx, host))
		entry = batch
	}

	if d != nil {
		lifecycle.FunctionInvoked()
	}
	synctest.Wait()
	start := time.Now()
	for i := range tc.inputs {
		name := "other"
		if i < len(order) {
			name = order[i]
		}
		require.NoError(t, entry.ConsumeTraces(ctx, oneSpan(name, byte(i+2))))
	}
	synctest.Wait()
	if d != nil {
		lifecycle.FunctionFinished()
	}
	require.Zero(t, time.Since(start))
	atFinish := sink.SpanCount()
	require.Equal(t, tc.wantAtFinish, atFinish)
	if tc.wantAtFinish == 0 {
		require.Zero(t, calls)
	}
	if !tc.immediateShutdown {
		// Let the worker run past the 200 ms timer without another invocation.
		time.Sleep(250 * time.Millisecond)
		synctest.Wait()
		require.Equal(t, tc.wantCalls, calls)
	}
	afterWait := sink.SpanCount()
	require.Equal(t, tc.wantAfterWait, afterWait)

	if d != nil {
		lifecycle.EnvironmentShutdown()
	}
	if batch != nil {
		require.NoError(t, batch.Shutdown(ctx))
	}
	require.NoError(t, cold.Shutdown(ctx))
	if d != nil {
		require.NoError(t, d.Shutdown(ctx))
	}
	if tc.immediateShutdown {
		require.Zero(t, time.Since(start))
	}
	t.Logf("coldstart calls=%d, spans at finish=%d, before shutdown=%d, after shutdown=%d", calls, atFinish, afterWait, sink.SpanCount())
	require.Equal(t, tc.wantCalls, calls)
	checkPair(t, sink, tc.inputs)
}
