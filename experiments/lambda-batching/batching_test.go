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
	"go.opentelemetry.io/collector/confmap"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/processor"
	"go.opentelemetry.io/collector/processor/batchprocessor"
	"go.opentelemetry.io/collector/processor/processortest"
	"go.opentelemetry.io/collector/processor/queuebatchprocessor"

	"github.com/open-telemetry/opentelemetry-lambda/collector/confmap/converter/disablequeuedretryconverter"
	"github.com/open-telemetry/opentelemetry-lambda/collector/extension/awslambdaextension"
	"github.com/open-telemetry/opentelemetry-lambda/collector/processor/decoupleprocessor"
)

type notifier struct{ awslambdaextension.Listener }

func (n *notifier) AddListener(l awslambdaextension.Listener) { n.Listener = l }

// Run serially because the Lambda extension's notifier is global.
func TestInvocationBoundary(t *testing.T) {
	for _, tc := range []struct {
		name               string
		upstream           processor.Factory
		wait               bool
		finishWhilePending bool
		wantAtFinish       int
		thresholdOne       bool
		queueOne           bool
		delayForward       bool
	}{
		{name: "decouple", wantAtFinish: 1},
		{name: "batch_then_decouple", upstream: batchprocessor.NewFactory()},
		{name: "queue_batch_then_decouple", upstream: queuebatchprocessor.NewFactory()},
		{name: "queue_batch_wait_then_decouple", upstream: queuebatchprocessor.NewFactory(), wait: true, wantAtFinish: 1},
		{name: "finish_during_wait", upstream: queuebatchprocessor.NewFactory(), wait: true, finishWhilePending: true},
		{name: "batch_send_one", upstream: batchprocessor.NewFactory(), thresholdOne: true, wantAtFinish: 1},
		{name: "queue_batch_min_one", upstream: queuebatchprocessor.NewFactory(), thresholdOne: true, wantAtFinish: 1},
		{name: "queue_batch_queue_one", upstream: queuebatchprocessor.NewFactory(), queueOne: true},
		{name: "queue_batch_min_one_wait", upstream: queuebatchprocessor.NewFactory(), thresholdOne: true, wait: true, wantAtFinish: 1},
		{name: "queue_batch_min_one_delayed_handoff", upstream: queuebatchprocessor.NewFactory(), thresholdOne: true, delayForward: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				defer awslambdaextension.SetNotifier(awslambdaextension.GetNotifier())
				lifecycle := &notifier{}
				awslambdaextension.SetNotifier(lifecycle)
				ctx := t.Context()
				sink := new(consumertest.LogsSink)
				host := componenttest.NewNopHost()
				f := decoupleprocessor.NewFactory()
				d, err := f.CreateLogs(ctx, processortest.NewNopSettings(f.Type()), f.CreateDefaultConfig(), sink)
				require.NoError(t, err)
				require.NotNil(t, lifecycle.Listener)
				require.NoError(t, d.Start(ctx, host))
				entry := d
				entered, release := make(chan struct{}), make(chan struct{})
				if u := tc.upstream; u != nil {
					cfg := u.CreateDefaultConfig()
					if tc.thresholdOne {
						switch c := cfg.(type) {
						case *queuebatchprocessor.Config:
							c.Batch.Get().MinSize = 1
						case *batchprocessor.Config:
							c.SendBatchSize = 1
						}
					}
					if tc.queueOne {
						cfg.(*queuebatchprocessor.Config).QueueSize = 1
					}
					if tc.wait {
						cfg.(*queuebatchprocessor.Config).WaitForResult = true
					}
					if c, ok := cfg.(*queuebatchprocessor.Config); ok {
						require.NoError(t, c.Validate())
					}
					var downstream consumer.Logs = d
					if tc.delayForward {
						// Hold the worker just before the handoff to decouple.
						// This models one possible ordering, not a production delay.
						downstream, err = consumer.NewLogs(func(ctx context.Context, logs plog.Logs) error {
							close(entered)
							<-release
							return d.ConsumeLogs(ctx, logs)
						})
						require.NoError(t, err)
					}
					entry, err = u.CreateLogs(ctx, processortest.NewNopSettings(u.Type()), cfg, downstream)
					require.NoError(t, err)
					require.NoError(t, entry.Start(ctx, host))
				}

				lifecycle.FunctionInvoked()
				synctest.Wait()
				logs := plog.NewLogs()
				logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("one")
				start := time.Now()
				done := make(chan error, 1)
				var elapsed time.Duration
				go func() {
					err := entry.ConsumeLogs(ctx, logs)
					elapsed = time.Since(start)
					done <- err
				}()
				if tc.finishWhilePending {
					synctest.Wait()
					require.Empty(t, done)
				} else {
					require.NoError(t, <-done)
				}
				synctest.Wait()
				if tc.delayForward {
					<-entered
				}
				if tc.thresholdOne || tc.queueOne {
					require.Zero(t, time.Since(start), "the invocation must finish before any timer fires")
				}
				lifecycle.FunctionFinished()
				first := sink.LogRecordCount()
				if tc.delayForward {
					close(release)
					synctest.Wait()
				}
				if tc.finishWhilePending {
					synctest.Wait()
					require.Empty(t, done)
					require.Zero(t, time.Since(start))
					require.NoError(t, <-done)
				}

				// Advance virtual time while decouple's forwarder is stopped.
				time.Sleep(time.Second)
				synctest.Wait()
				stopped := sink.LogRecordCount()
				lifecycle.FunctionInvoked()
				synctest.Wait()
				lifecycle.FunctionFinished()
				second := sink.LogRecordCount()
				lifecycle.EnvironmentShutdown()
				if tc.upstream != nil {
					require.NoError(t, entry.Shutdown(ctx))
				}
				require.NoError(t, d.Shutdown(ctx))
				t.Logf("ConsumeLogs=%s, first finish=%d, after timer=%d, second finish=%d, shutdown=%d",
					elapsed, first, stopped, second, sink.LogRecordCount())
				require.Equal(t, tc.wantAtFinish, first)
				require.Equal(t, first, stopped)
				require.Equal(t, 1, second)
				require.Equal(t, 1, sink.LogRecordCount())
				if tc.wait && !tc.thresholdOne {
					require.Equal(t, 200*time.Millisecond, elapsed)
				} else {
					require.Zero(t, elapsed)
				}
			})
		})
	}
}

func TestQueueControls(t *testing.T) {
	f := queuebatchprocessor.NewFactory()
	require.ErrorContains(t, confmap.NewFromStringMap(map[string]any{"enabled": false}).Unmarshal(f.CreateDefaultConfig()), "enabled")
	cfg := f.CreateDefaultConfig().(*queuebatchprocessor.Config)
	require.NoError(t, confmap.NewFromStringMap(map[string]any{"batch::enabled": false}).Unmarshal(cfg))
	require.False(t, cfg.Batch.HasValue())
	require.Positive(t, cfg.QueueSize)
	require.NoError(t, cfg.Validate())
	cfg.QueueSize = 0
	require.ErrorContains(t, cfg.Validate(), "queue_size")

	conf := confmap.NewFromStringMap(map[string]any{
		"exporters::otlp/test::sending_queue::enabled":                         true,
		"exporters::prometheus_remote_write/test::remote_write_queue::enabled": true,
		"processors::queue_batch::queue_size":                                  10,
	})
	c := disablequeuedretryconverter.NewFactory().Create(confmap.ConverterSettings{})
	require.NoError(t, c.Convert(t.Context(), conf))
	require.Equal(t, false, conf.Get("exporters::otlp/test::sending_queue::enabled"))
	require.Equal(t, true, conf.Get("exporters::prometheus_remote_write/test::remote_write_queue::enabled"))
	require.Equal(t, 10, conf.Get("processors::queue_batch::queue_size"))
}
