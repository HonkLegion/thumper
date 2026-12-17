package thumper

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/HonkLegion/thumper/amqp"
	thumperv1 "github.com/HonkLegion/thumper/proto/thumper/v1"
	amqp091 "github.com/rabbitmq/amqp091-go"
	"google.golang.org/protobuf/types/known/emptypb"
)

const defaultRPCTimeout = 30 * time.Second

type rpc struct {
	plugin *Plugin
}

func rpcCtx(timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		timeout = defaultRPCTimeout
	}
	return context.WithTimeout(context.Background(), timeout)
}

// reply fills out from err, see setResult. Errors stored in the reply are logged here,
// because RoadRunner only sees returned ones.
func (r *rpc) reply(out *thumperv1.Result, method string, err error) error {
	if err = setResult(out, err); err != nil || out.GetKind() == "" {
		return err
	}
	r.plugin.log.Warn("rabbitmq operation failed",
		slog.String("method", method),
		slog.String("kind", out.GetKind()),
		slog.Int("code", int(out.GetCode())),
		slog.String("reason", out.GetReason()))
	return nil
}

func toTable(fields map[string]*thumperv1.Value) amqp091.Table {
	if len(fields) == 0 {
		return nil
	}
	t := make(amqp091.Table, len(fields))
	for k, v := range fields {
		t[k] = fromValue(v)
	}
	return t
}

func fromValue(v *thumperv1.Value) any {
	switch kind := v.GetKind().(type) {
	case *thumperv1.Value_IntValue:
		return kind.IntValue
	case *thumperv1.Value_FloatValue:
		return kind.FloatValue
	case *thumperv1.Value_StringValue:
		return kind.StringValue
	case *thumperv1.Value_BoolValue:
		return kind.BoolValue
	case *thumperv1.Value_BytesValue:
		return kind.BytesValue
	case *thumperv1.Value_TableValue:
		return toTable(kind.TableValue.GetFields())
	case *thumperv1.Value_ListValue:
		items := kind.ListValue.GetItems()
		list := make([]any, len(items))
		for i, item := range items {
			list[i] = fromValue(item)
		}
		return list
	case nil:
		return nil
	default:
		// A kind added to the proto file without a case here. TestFromValueHandlesEveryKind catches it.
		panic(fmt.Sprintf("thumper: unhandled value kind %T", kind))
	}
}

func (r *rpc) Publish(req *thumperv1.PublishRequest, out *thumperv1.Result) error {
	ctx, cancel := rpcCtx(req.GetTimeout().AsDuration())
	defer cancel()
	return r.reply(out, "Publish", r.plugin.getPublisher().Publish(
		ctx,
		amqp091.Publishing{
			Headers:      toTable(req.GetHeaders()),
			ContentType:  req.GetContentType(),
			Body:         req.GetBody(),
			DeliveryMode: amqp091.Persistent,
		},
		amqp.PublishOptions{
			Exchange:   req.GetExchange(),
			RoutingKey: req.GetKey(),
		},
	))
}

func (r *rpc) DeclareExchange(req *thumperv1.DeclareExchangeRequest, out *thumperv1.Result) error {
	ctx, cancel := rpcCtx(req.GetTimeout().AsDuration())
	defer cancel()
	return r.reply(out, "DeclareExchange", r.plugin.getPublisher().DeclareExchange(ctx, amqp.ExchangeOptions{
		Name:       req.GetName(),
		Kind:       req.GetKind(),
		Durable:    req.GetDurable(),
		AutoDelete: req.GetAutoDelete(),
		Internal:   req.GetInternal(),
		NoWait:     req.GetNoWait(),
		Args:       toTable(req.GetArgs()),
	}))
}

func (r *rpc) DeclareQueue(req *thumperv1.DeclareQueueRequest, out *thumperv1.Result) error {
	ctx, cancel := rpcCtx(req.GetTimeout().AsDuration())
	defer cancel()
	_, err := r.plugin.getPublisher().DeclareQueue(ctx, amqp.QueueOptions{
		Name:       req.GetName(),
		Durable:    req.GetDurable(),
		AutoDelete: req.GetAutoDelete(),
		Exclusive:  req.GetExclusive(),
		NoWait:     req.GetNoWait(),
		Args:       toTable(req.GetArgs()),
	})
	return r.reply(out, "DeclareQueue", err)
}

func (r *rpc) BindQueue(req *thumperv1.BindQueueRequest, out *thumperv1.Result) error {
	ctx, cancel := rpcCtx(req.GetTimeout().AsDuration())
	defer cancel()
	return r.reply(out, "BindQueue", r.plugin.getPublisher().DeclareBinding(ctx, amqp.BindingOptions{
		Queue:      req.GetQueue(),
		Exchange:   req.GetExchange(),
		RoutingKey: req.GetKey(),
		NoWait:     req.GetNoWait(),
		Args:       toTable(req.GetArgs()),
	}))
}

func (r *rpc) Status(_ *emptypb.Empty, out *thumperv1.StatusResponse) error {
	r.plugin.mu.RLock()
	out.Consumers = make(map[string]*thumperv1.ConsumerStatus, len(r.plugin.runners))
	for name, runner := range r.plugin.runners {
		s := runner.Status()
		cc := r.plugin.cfg.Consumers[name]
		out.Consumers[name] = &thumperv1.ConsumerStatus{
			Queue:       s.Queue,
			Enabled:     *cc.Enabled,
			Running:     s.Running,
			Concurrency: int32(s.Concurrency),
			Prefetch:    int32(cc.Prefetch),
		}
	}
	r.plugin.mu.RUnlock()

	workers := r.plugin.Workers()
	out.Workers = make([]*thumperv1.WorkerStatus, len(workers))
	for i, w := range workers {
		out.Workers[i] = &thumperv1.WorkerStatus{
			Pid:         w.Pid,
			Status:      w.Status,
			NumExecs:    w.NumExecs,
			Created:     w.Created,
			MemoryUsage: w.MemoryUsage,
			CpuPercent:  w.CPUPercent,
			Command:     w.Command,
			StatusStr:   w.StatusStr,
		}
	}
	return nil
}

func (r *rpc) SetConcurrency(req *thumperv1.SetConcurrencyRequest, _ *emptypb.Empty) error {
	name, concurrency := req.GetName(), int(req.GetConcurrency())

	r.plugin.mu.Lock()
	runner, ok := r.plugin.runners[name]
	if ok {
		r.plugin.cfg.Consumers[name].Concurrency = concurrency
	}
	r.plugin.mu.Unlock()

	if !ok {
		return fmt.Errorf("consumer %q not found", name)
	}
	runner.Resize(concurrency)
	r.plugin.metrics.consumerConcurrency.WithLabelValues(name, runner.Status().Queue).Set(float64(concurrency))
	r.plugin.log.Info("consumer concurrency changed via rpc",
		slog.String("name", name),
		slog.Int("concurrency", concurrency))
	return nil
}

func (r *rpc) SetWorkers(req *thumperv1.SetWorkersRequest, _ *emptypb.Empty) error {
	workers := int(req.GetWorkers())
	if workers < 1 {
		return fmt.Errorf("workers must be at least 1")
	}
	r.plugin.mu.RLock()
	wp := r.plugin.wp
	r.plugin.mu.RUnlock()
	if wp == nil {
		return fmt.Errorf("worker pool not started")
	}
	if err := wp.Resize(workers); err != nil {
		return err
	}
	r.plugin.log.Info("worker count changed via rpc", slog.Int("workers", workers))
	return nil
}

// setEnabled updates the persisted enabled flag for a consumer and reports
// whether the consumer exists. It must be called without p.mu held.
func (r *rpc) setEnabled(name string, enabled bool) error {
	r.plugin.mu.Lock()
	defer r.plugin.mu.Unlock()
	if _, ok := r.plugin.runners[name]; !ok {
		return fmt.Errorf("consumer %q not found", name)
	}
	if enabled && r.plugin.cfg.DisableConsumers {
		return fmt.Errorf("consuming is disabled for this instance (disable_consumers)")
	}
	r.plugin.cfg.Consumers[name].Enabled = &enabled
	return nil
}

func (r *rpc) EnableConsumer(req *thumperv1.ConsumerRequest, _ *emptypb.Empty) error {
	if err := r.setEnabled(req.GetName(), true); err != nil {
		return err
	}
	r.plugin.log.Info("enabling consumer via rpc", slog.String("name", req.GetName()))
	return r.plugin.startRunner(req.GetName())
}

func (r *rpc) DisableConsumer(req *thumperv1.ConsumerRequest, _ *emptypb.Empty) error {
	if err := r.setEnabled(req.GetName(), false); err != nil {
		return err
	}
	r.plugin.log.Info("disabling consumer via rpc", slog.String("name", req.GetName()))
	if d := r.plugin.stopRunner(req.GetName()); d != nil {
		<-d
	}
	return nil
}
