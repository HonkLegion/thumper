package thumper

import (
	"context"
	"errors"

	"github.com/HonkLegion/thumper/amqp"
	thumperv1 "github.com/HonkLegion/thumper/proto/thumper/v1"
	amqp091 "github.com/rabbitmq/amqp091-go"
)

// Error kinds understood by the PHP client (Thumper\Exception\ThumperException).
const (
	errKindAMQP       = "amqp"       // the broker refused the operation, code is the AMQP reply code
	errKindNack       = "nack"       // the broker nacked a published message
	errKindTimeout    = "timeout"    // the operation did not finish in time
	errKindConnection = "connection" // no usable connection to the broker
)

// setResult stores a RabbitMQ error in the reply and returns nil.
// Any other error is returned unchanged.
func setResult(out *thumperv1.Result, err error) error {
	if err == nil {
		return nil
	}

	var amqpErr *amqp091.Error
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		out.Kind, out.Reason = errKindTimeout, err.Error()
	case errors.Is(err, amqp.ErrNacked):
		out.Kind, out.Reason = errKindNack, err.Error()
	// amqp091.ErrClosed is an *amqp091.Error too, so it has to be matched before the broker errors
	case errors.Is(err, amqp.ErrClosed), errors.Is(err, amqp091.ErrClosed):
		out.Kind, out.Reason = errKindConnection, err.Error()
	case errors.As(err, &amqpErr):
		out.Kind, out.Code, out.Reason = errKindAMQP, int32(amqpErr.Code), amqpErr.Reason
	default:
		return err
	}
	return nil
}
